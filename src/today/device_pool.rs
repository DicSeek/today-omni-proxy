use std::{
    collections::{BTreeMap, HashSet},
    sync::{Arc, Mutex},
};

use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex as AsyncMutex, Notify, futures::Notified, oneshot};

use crate::{
    bridge::tool_mapper::ToolMapper,
    config::GatewayConfig,
    security::secret_store::{SecretStore, StorageMode},
};

use super::{
    account_pool::storage_error,
    background_tasks::BackgroundTasks,
    http_client::{DeviceRegistration, HttpErrorKind, TodayHttpClient, TodayHttpError},
};

#[derive(Clone, Default, Serialize, Deserialize)]
struct DeviceSlot {
    id: Option<String>,
    synced_hash: Option<String>,
}

#[derive(Default)]
struct Devices {
    slots: BTreeMap<String, Vec<DeviceSlot>>,
    leased: HashSet<(String, usize)>,
}

struct PoolInner {
    devices: Mutex<Devices>,
    store: SecretStore,
    http: TodayHttpClient,
    max_slots: usize,
    tasks: BackgroundTasks,
    slot_released: Notify,
}

#[derive(Clone)]
pub struct DevicePool(Arc<PoolInner>);

#[derive(Serialize)]
pub struct DeviceSnapshot {
    pub device_id: String,
    pub leased: bool,
}

pub struct DeviceLease {
    reservation: Arc<LeaseReservation>,
    device_id: String,
}

pub(crate) struct LeaseReservation {
    pool: DevicePool,
    account_id: String,
    index: usize,
    catalog_lock: AsyncMutex<()>,
}

impl DevicePool {
    pub fn open(config: &GatewayConfig, mode: StorageMode) -> Result<Self, TodayHttpError> {
        let store = SecretStore::new(config.data_dir.join("devices.json"), mode);
        Self::new(
            store,
            TodayHttpClient::new(config)?,
            config.max_devices_per_account,
        )
    }

    pub fn new(
        store: SecretStore,
        http: TodayHttpClient,
        max_slots: usize,
    ) -> Result<Self, TodayHttpError> {
        if max_slots == 0 {
            return Err(TodayHttpError::new(
                HttpErrorKind::Configuration,
                "connector pool has zero slots",
            ));
        }
        let slots = store.load().map_err(storage_error)?.unwrap_or_default();
        Ok(Self(Arc::new(PoolInner {
            devices: Mutex::new(Devices {
                slots,
                leased: HashSet::new(),
            }),
            store,
            http,
            max_slots,
            tasks: BackgroundTasks::default(),
            slot_released: Notify::new(),
        })))
    }

    pub fn snapshots(&self, account_id: &str) -> Vec<DeviceSnapshot> {
        let devices = self.0.devices.lock().unwrap();
        devices
            .slots
            .get(account_id)
            .into_iter()
            .flatten()
            .enumerate()
            .filter_map(|(index, slot)| {
                Some(DeviceSnapshot {
                    device_id: slot.id.clone()?,
                    leased: devices.leased.contains(&(account_id.to_owned(), index)),
                })
            })
            .collect()
    }

    pub fn remove_account(&self, account_id: &str) -> Result<(), TodayHttpError> {
        let mut devices = self.0.devices.lock().unwrap();
        let removed = devices.slots.remove(account_id).is_some();
        let before = devices.leased.len();
        devices.leased.retain(|(id, _)| id != account_id);
        let released = devices.leased.len() < before;
        if removed {
            self.0.store.save(&devices.slots).map_err(storage_error)?;
        }
        drop(devices);
        if released {
            self.0.slot_released.notify_waiters();
        }
        Ok(())
    }

    pub fn slot_notified(&self) -> Notified<'_> {
        self.0.slot_released.notified()
    }

    pub fn notify_slot_available(&self) {
        self.0.slot_released.notify_waiters();
    }

    pub(super) async fn shutdown(&self) {
        self.0.tasks.shutdown().await;
    }

    pub async fn acquire(
        &self,
        account_id: &str,
        jwt: &str,
        tools_hash: &str,
    ) -> Result<DeviceLease, TodayHttpError> {
        self.try_acquire(account_id, jwt, tools_hash)
            .await?
            .ok_or_else(|| {
                TodayHttpError::new(HttpErrorKind::Unavailable, "no free connector device slot")
            })
    }

    pub async fn try_acquire(
        &self,
        account_id: &str,
        jwt: &str,
        tools_hash: &str,
    ) -> Result<Option<DeviceLease>, TodayHttpError> {
        let (index, id) = {
            let mut devices = self.0.devices.lock().unwrap();
            let slots = devices
                .slots
                .get(account_id)
                .map(Vec::as_slice)
                .unwrap_or_default();
            let Some(index) = (0..self.0.max_slots)
                .filter(|index| !devices.leased.contains(&(account_id.to_owned(), *index)))
                .min_by_key(|index| {
                    let slot = slots.get(*index);
                    let preference = match slot {
                        Some(slot) if slot.synced_hash.as_deref() == Some(tools_hash) => 0,
                        Some(slot) if slot.synced_hash.is_some() => 2,
                        _ => 1,
                    };
                    (preference, *index)
                })
            else {
                return Ok(None);
            };
            let id = slots.get(index).and_then(|slot| slot.id.clone());
            devices.leased.insert((account_id.to_owned(), index));
            (index, id)
        };
        let mut lease = DeviceLease {
            reservation: Arc::new(LeaseReservation {
                pool: self.clone(),
                account_id: account_id.into(),
                index,
                catalog_lock: AsyncMutex::new(()),
            }),
            device_id: id.unwrap_or_default(),
        };
        if lease.device_id.is_empty() {
            let digest = hex::encode(Sha256::digest(format!("{account_id}\0{index}").as_bytes()));
            let registration = DeviceRegistration::connector(format!("codex-{}", &digest[..32]));
            let id = self.0.http.register_device(jwt, &registration).await?;
            lease.reservation.update_slots(|slots| {
                if slots.iter().enumerate().any(|(position, slot)| {
                    position != index && slot.id.as_deref() == Some(id.as_str())
                }) {
                    return Err(TodayHttpError::invalid("register connector device"));
                }
                if slots.len() <= index {
                    slots.resize_with(index + 1, DeviceSlot::default);
                }
                slots[index] = DeviceSlot {
                    id: Some(id.clone()),
                    synced_hash: None,
                };
                Ok(())
            })?;
            lease.device_id = id;
        }
        Ok(Some(lease))
    }
}

impl DeviceLease {
    pub fn device_id(&self) -> &str {
        &self.device_id
    }

    pub fn account_id(&self) -> &str {
        &self.reservation.account_id
    }

    pub fn release(self) {}

    pub(crate) fn pin(&self) -> Arc<LeaseReservation> {
        self.reservation.clone()
    }

    /// The caller completes the WebSocket hello handshake before synchronizing the catalog.
    pub async fn sync_tools(
        &mut self,
        jwt: &str,
        mapper: &ToolMapper,
    ) -> Result<(), TodayHttpError> {
        let reservation = self.pin();
        let device_id = self.device_id.clone();
        let jwt = jwt.to_owned();
        let mapper = mapper.clone();
        // The reservation outlives any cancelled waiter until the catalog PUT settles.
        let (reply, result) = oneshot::channel();
        self.reservation.pool.0.tasks.spawn(async move {
            let outcome = reservation.sync_tools(&jwt, &device_id, &mapper).await;
            let _ = reply.send(outcome);
        });
        result.await.map_err(|_| {
            TodayHttpError::new(HttpErrorKind::Unavailable, "connector catalog task stopped")
        })?
    }
}

impl LeaseReservation {
    async fn sync_tools(
        &self,
        jwt: &str,
        device_id: &str,
        mapper: &ToolMapper,
    ) -> Result<(), TodayHttpError> {
        let _guard = self.catalog_lock.lock().await;
        let pool = &self.pool;
        let index = self.index;
        let old_hash = pool.0.devices.lock().unwrap().slots[&self.account_id][index]
            .synced_hash
            .clone();
        if old_hash.as_deref() == Some(&mapper.tools_hash) {
            return Ok(());
        }
        if old_hash.is_some() {
            self.update_slots(|slots| {
                slots[index].synced_hash = None;
                Ok(())
            })?;
        }
        let connectors: Vec<_> = mapper
            .tools
            .iter()
            .map(|tool| {
                json!({
                    "connectorId": tool.capability_id,
                    "granted": true,
                })
            })
            .collect();
        let catalog = json!({
            "tools": mapper.tools,
            "connectorSnapshot": {
                "connectors": connectors,
                "timestamp": Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            }
        });
        pool.0
            .http
            .put_device_tools(jwt, device_id, &catalog)
            .await?;
        self.update_slots(|slots| {
            slots[index].synced_hash = Some(mapper.tools_hash.clone());
            Ok(())
        })
    }

    fn update_slots(
        &self,
        change: impl FnOnce(&mut Vec<DeviceSlot>) -> Result<(), TodayHttpError>,
    ) -> Result<(), TodayHttpError> {
        let pool = &self.pool;
        let mut devices = pool.0.devices.lock().unwrap();
        let mut next = devices.slots.clone();
        change(next.entry(self.account_id.clone()).or_default())?;
        pool.0.store.save(&next).map_err(storage_error)?;
        devices.slots = next;
        Ok(())
    }
}

impl Drop for LeaseReservation {
    fn drop(&mut self) {
        self.pool
            .0
            .devices
            .lock()
            .unwrap()
            .leased
            .remove(&(self.account_id.clone(), self.index));
        self.pool.0.slot_released.notify_waiters();
    }
}
