use std::{
    collections::{BTreeMap, HashSet},
    sync::{Arc, Mutex},
};

use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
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
    stealth,
};

const REGISTRATION_VERSION: u8 = 1;

#[derive(Clone, Default, Serialize, Deserialize)]
struct DeviceSlot {
    id: Option<String>,
    synced_hash: Option<String>,
    #[serde(default)]
    registration_version: u8,
}

#[derive(Default)]
struct Devices {
    slots: BTreeMap<String, Vec<DeviceSlot>>,
    leased: HashSet<(String, usize)>,
    draining: HashSet<String>,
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
    // Only a successful PUT on the current WebSocket can populate this cache.
    // The persisted hash is a slot-selection hint, never proof of cloud state.
    catalog_lock: AsyncMutex<Option<String>>,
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
                draining: HashSet::new(),
            }),
            store,
            http,
            max_slots,
            tasks: BackgroundTasks::default(),
            slot_released: Notify::new(),
        })))
    }

    pub fn max_slots(&self) -> usize {
        self.0.max_slots
    }

    pub fn leased_count(&self, account_id: &str) -> usize {
        self.0
            .devices
            .lock()
            .unwrap()
            .leased
            .iter()
            .filter(|(id, _)| id == account_id)
            .count()
    }

    pub fn is_draining(&self, account_id: &str) -> bool {
        self.0.devices.lock().unwrap().draining.contains(account_id)
    }

    pub fn snapshots(&self, account_id: &str) -> Vec<DeviceSnapshot> {
        let devices = self.0.devices.lock().unwrap();
        if devices.draining.contains(account_id) {
            return Vec::new();
        }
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
        let has_active_lease = devices.leased.iter().any(|(id, _)| id == account_id);
        let removed = if has_active_lease {
            devices.draining.insert(account_id.to_owned());
            false
        } else {
            devices.draining.remove(account_id);
            devices.slots.remove(account_id).is_some()
        };
        if removed {
            self.0.store.save(&devices.slots).map_err(storage_error)?;
        }
        drop(devices);
        if has_active_lease {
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
        let (index, id, registration_version) = {
            let mut devices = self.0.devices.lock().unwrap();
            if devices.draining.contains(account_id) {
                return Err(account_removed_error());
            }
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
            let registration_version = slots.get(index).map_or(0, |slot| slot.registration_version);
            devices.leased.insert((account_id.to_owned(), index));
            (index, id, registration_version)
        };
        let mut lease = DeviceLease {
            reservation: Arc::new(LeaseReservation {
                pool: self.clone(),
                account_id: account_id.into(),
                index,
                catalog_lock: AsyncMutex::new(None),
            }),
            device_id: id.unwrap_or_default(),
        };
        // The persona belongs to the slot, not to the process: every slot of every
        // account registers a distinct machine id, name and user-agent, and the same slot
        // reproduces them byte for byte after a restart.
        let stealth = stealth::global();
        let persona = stealth.persona_for_slot(account_id, index);
        stealth.bind_device(&lease.device_id, persona.clone());
        // A version bump re-registers the slot; inside a sticky window that would replace a
        // device the upstream has just pushed back on, which is exactly the rotation the
        // sentinel forbids. Keep the registered device and let the upgrade wait.
        let sticky = !stealth.rotation_allowed(account_id);
        let re_register = lease.device_id.is_empty() || registration_version < REGISTRATION_VERSION;
        if re_register && (!sticky || lease.device_id.is_empty()) {
            let registration = if stealth.enabled() {
                DeviceRegistration::from_persona(
                    &persona,
                    stealth.config().os,
                    &stealth.config().app_version,
                )
            } else {
                use sha2::Digest;
                let digest = sha2::Sha256::digest(format!("{account_id}\0{index}").as_bytes());
                DeviceRegistration::legacy(format!("codex-{}", &hex::encode(digest)[..32]))
            };
            let id = self.0.http.register_device(jwt, &registration).await?;
            stealth.bind_device(&id, persona.clone());
            lease.reservation.update_slots(|slots| {
                if slots.iter().enumerate().any(|(position, slot)| {
                    position != index && slot.id.as_deref() == Some(id.as_str())
                }) {
                    return Err(TodayHttpError::invalid("register connector device"));
                }
                if slots.len() <= index {
                    slots.resize_with(index + 1, DeviceSlot::default);
                }
                let slot = slots.get_mut(index).ok_or_else(account_removed_error)?;
                if slot.id.as_deref() != Some(id.as_str()) {
                    slot.synced_hash = None;
                }
                slot.id = Some(id.clone());
                slot.registration_version = REGISTRATION_VERSION;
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

    /// Call after every successful WebSocket hello, including recovery.
    pub async fn invalidate_tool_sync(&mut self) {
        *self.reservation.catalog_lock.lock().await = None;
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
        let mut verified_hash = self.catalog_lock.lock().await;
        let pool = &self.pool;
        let index = self.index;
        let old_hash = {
            let devices = pool.0.devices.lock().unwrap();
            if devices.draining.contains(&self.account_id) {
                return Err(account_removed_error());
            }
            devices
                .slots
                .get(&self.account_id)
                .and_then(|slots| slots.get(index))
                .and_then(|slot| slot.synced_hash.clone())
        };
        // Empty requests must never erase a workspace catalog, including one
        // whose persisted hash is missing or stale. Invocation policy remains
        // enforced by the request's mapper in the session actor.
        if mapper.tools.is_empty() {
            *verified_hash = None;
            return Ok(());
        }
        if mapper.omitted_tools > 0 {
            tracing::warn!(
                advertised_tools = mapper.tools.len(),
                omitted_tools = mapper.omitted_tools,
                "Limiting the advertised Today tool catalog to the upstream cap"
            );
        }
        if verified_hash.as_deref() == Some(&mapper.tools_hash) {
            return Ok(());
        }
        *verified_hash = None;
        if old_hash.is_some() {
            self.update_slots(|slots| {
                let slot = slots.get_mut(index).ok_or_else(account_removed_error)?;
                slot.synced_hash = None;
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
            let slot = slots.get_mut(index).ok_or_else(account_removed_error)?;
            slot.synced_hash = Some(mapper.tools_hash.clone());
            Ok(())
        })?;
        *verified_hash = Some(mapper.tools_hash.clone());
        Ok(())
    }

    fn update_slots(
        &self,
        change: impl FnOnce(&mut Vec<DeviceSlot>) -> Result<(), TodayHttpError>,
    ) -> Result<(), TodayHttpError> {
        let pool = &self.pool;
        let mut devices = pool.0.devices.lock().unwrap();
        if devices.draining.contains(&self.account_id) {
            return Err(account_removed_error());
        }
        let mut next = devices.slots.clone();
        change(next.entry(self.account_id.clone()).or_default())?;
        pool.0.store.save(&next).map_err(storage_error)?;
        devices.slots = next;
        Ok(())
    }
}

fn account_removed_error() -> TodayHttpError {
    TodayHttpError::new(HttpErrorKind::Unavailable, "Today account was removed")
}

impl Drop for LeaseReservation {
    fn drop(&mut self) {
        let mut devices = self.pool.0.devices.lock().unwrap();
        devices
            .leased
            .remove(&(self.account_id.clone(), self.index));
        let still_leased = devices.leased.iter().any(|(id, _)| id == &self.account_id);
        if !still_leased
            && devices.draining.remove(&self.account_id)
            && devices.slots.remove(&self.account_id).is_some()
        {
            let _ = self.pool.0.store.save(&devices.slots);
        }
        drop(devices);
        self.pool.0.slot_released.notify_waiters();
    }
}
