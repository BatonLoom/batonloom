use crate::ipc::crypto::{ct_eq, hex_encode, random_bytes, sha256, sha256_hex};
use crate::ipc::transport::{
    current_owner_id, ensure_private_subdir, read_verified_owner_only_file, write_owner_only_file,
};
use anyhow::{Context, Result, bail};
use batonloom_core::{Clock, ProjectId, RunId, SessionId};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub const DEFAULT_INVITE_TTL_MS: u64 = 60_000;
pub const INVITES_SUBDIR: &str = "invites";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InviteFilePayload {
    pub v: u32,
    pub invite_id: String,
    pub daemon_generation: u64,
    pub mode: String,
    pub secret: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IssuedInvite {
    pub invite_id: String,
    pub invite_file: String,
    pub expires_in_ms: u64,
    pub daemon_generation: u64,
}

#[derive(Debug)]
struct StoredInvite {
    invite_id: String,
    verifier: [u8; 32],
    daemon_generation: u64,
    owner_id: String,
    project_id: ProjectId,
    run_id: RunId,
    session_id: SessionId,
    mode: String,
    allow_replace: bool,
    expires_at_mono_ms: u64,
    file_path: PathBuf,
    operator_request_id: String,
    payload_digest: String,
    consumed: bool,
    turn_id: Option<String>,
}

pub struct ConsumedInvite {
    pub project_id: ProjectId,
    pub run_id: RunId,
    pub session_id: SessionId,
    pub allow_replace: bool,
    pub mode: String,
    /// Set when the invite belongs to one managed turn and ends with it.
    pub turn_id: Option<String>,
}

pub struct InviteManager {
    invites_dir: PathBuf,
    daemon_generation: u64,
    owner_id: String,
    invite_ttl_ms: u64,
    clock: Arc<dyn Clock>,
    next_id: u64,
    by_id: BTreeMap<String, StoredInvite>,
    by_request_id: BTreeMap<String, String>,
}

impl InviteManager {
    pub fn new(
        state_dir: &Path,
        daemon_generation: u64,
        invite_ttl_ms: u64,
        clock: Arc<dyn Clock>,
    ) -> Result<Self> {
        let invites_dir = ensure_private_subdir(state_dir, INVITES_SUBDIR)?;
        let owner_id = current_owner_id()?;
        Ok(Self {
            invites_dir,
            daemon_generation,
            owner_id,
            invite_ttl_ms: invite_ttl_ms.max(50),
            clock,
            next_id: 1,
            by_id: BTreeMap::new(),
            by_request_id: BTreeMap::new(),
        })
    }

    pub fn sweep_expired(&mut self) {
        let now_mono = self.clock.now().mono_ms;
        let expired: Vec<String> = self
            .by_id
            .iter()
            .filter(|(_, inv)| !inv.consumed && now_mono >= inv.expires_at_mono_ms)
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired {
            if let Some(inv) = self.by_id.remove(&id) {
                let _ = fs::remove_file(&inv.file_path);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn issue_invite(
        &mut self,
        operator_request_id: String,
        project_id: ProjectId,
        run_id: RunId,
        session_id: SessionId,
        mode: String,
        allow_replace: bool,
    ) -> Result<IssuedInvite> {
        self.sweep_expired();
        let digest = sha256_hex(
            format!(
                "{}|{}|{}|{}|{}",
                project_id.as_str(),
                run_id.as_str(),
                session_id.as_str(),
                mode,
                allow_replace
            )
            .as_bytes(),
        );
        let now_mono = self.clock.now().mono_ms;

        if let Some(existing_id) = self.by_request_id.get(&operator_request_id) {
            if let Some(existing) = self.by_id.get(existing_id) {
                if existing.payload_digest != digest {
                    bail!("ID_REUSE: request_id reused with different invite parameters");
                }
                if existing.consumed || now_mono >= existing.expires_at_mono_ms {
                    bail!("INVITE_EXPIRED_OR_USED: cannot reissue consumed or expired credential");
                }
                if !existing.file_path.exists() {
                    bail!("INVITE_EXPIRED_OR_USED: invite file no longer exists");
                }
                return Ok(IssuedInvite {
                    invite_id: existing.invite_id.clone(),
                    invite_file: existing.file_path.to_string_lossy().into_owned(),
                    expires_in_ms: existing.expires_at_mono_ms.saturating_sub(now_mono),
                    daemon_generation: existing.daemon_generation,
                });
            }
            bail!("INVITE_EXPIRED_OR_USED: previous invitation for request_id is no longer valid");
        }

        let invite_id = format!("inv-{}-{}", self.daemon_generation, self.next_id);
        self.next_id += 1;

        // 256 bits of OS CSPRNG entropy (>= 128 bits required).
        let secret_bytes = random_bytes::<32>()?;
        let secret_hex = hex_encode(&secret_bytes);
        let verifier = sha256(secret_hex.as_bytes());
        let file_name = format!("{invite_id}.json");
        let file_path = self.invites_dir.join(file_name);

        let payload = InviteFilePayload {
            v: 1,
            invite_id: invite_id.clone(),
            daemon_generation: self.daemon_generation,
            mode: mode.clone(),
            secret: secret_hex,
        };
        let encoded = serde_json::to_vec(&payload)?;
        write_owner_only_file(&file_path, &encoded, false)
            .context("failed to write exclusive owner-only invite file")?;

        let expires_at_mono_ms = now_mono.saturating_add(self.invite_ttl_ms);
        self.by_request_id
            .insert(operator_request_id.clone(), invite_id.clone());
        self.by_id.insert(
            invite_id.clone(),
            StoredInvite {
                invite_id: invite_id.clone(),
                verifier,
                daemon_generation: self.daemon_generation,
                owner_id: self.owner_id.clone(),
                project_id,
                run_id,
                session_id,
                mode,
                allow_replace,
                expires_at_mono_ms,
                file_path: file_path.clone(),
                operator_request_id,
                payload_digest: digest,
                consumed: false,
                turn_id: None,
            },
        );

        Ok(IssuedInvite {
            invite_id,
            invite_file: file_path.to_string_lossy().into_owned(),
            expires_in_ms: self.invite_ttl_ms,
            daemon_generation: self.daemon_generation,
        })
    }

    /// Issue an invite for one managed turn. It never replaces an existing connection.
    pub fn issue_turn_invite(
        &mut self,
        turn_id: &str,
        project_id: ProjectId,
        run_id: RunId,
        session_id: SessionId,
        mode: String,
    ) -> Result<IssuedInvite> {
        let issued = self.issue_invite(
            format!("turn-access:{turn_id}"),
            project_id,
            run_id,
            session_id,
            mode,
            false,
        )?;
        if let Some(stored) = self.by_id.get_mut(&issued.invite_id) {
            stored.turn_id = Some(turn_id.to_owned());
        }
        Ok(issued)
    }

    /// Drop an unused invite. Consumed invites are already gone.
    pub fn revoke_invite(&mut self, invite_id: &str) {
        if let Some(stored) = self.by_id.remove(invite_id) {
            let _ = fs::remove_file(&stored.file_path);
        }
    }

    /// Atomically verify and consume an invitation. Any failure fails closed without leaking reason details.
    pub fn consume_invite(
        &mut self,
        invite_id: &str,
        secret: &str,
        presented_generation: u64,
        peer_owner_id: &str,
        intended_mode: &str,
    ) -> Result<ConsumedInvite> {
        self.sweep_expired();
        let now_mono = self.clock.now().mono_ms;
        let Some(mut stored) = self.by_id.remove(invite_id) else {
            bail!("invalid or expired invitation");
        };
        let _ = fs::remove_file(&stored.file_path);

        if stored.consumed {
            bail!("invitation already consumed");
        }
        stored.consumed = true;
        if stored.daemon_generation != self.daemon_generation
            || presented_generation != self.daemon_generation
        {
            bail!("invitation daemon generation mismatch");
        }
        if stored.owner_id != peer_owner_id {
            bail!("invitation owner mismatch");
        }
        if stored.mode != intended_mode {
            bail!("invitation mode mismatch");
        }
        if now_mono >= stored.expires_at_mono_ms {
            bail!("invitation expired");
        }
        let candidate_verifier = sha256(secret.as_bytes());
        if !ct_eq(&candidate_verifier, &stored.verifier) {
            bail!("invalid invitation credential");
        }

        // Keep tombstone via `by_request_id` pointing to removed ID so replay fails closed.
        let _ = &stored.operator_request_id;
        Ok(ConsumedInvite {
            project_id: stored.project_id,
            run_id: stored.run_id,
            session_id: stored.session_id,
            allow_replace: stored.allow_replace,
            mode: stored.mode,
            turn_id: stored.turn_id,
        })
    }

    /// Remove all unconsumed invite files on clean daemon shutdown.
    pub fn purge_all_files(&mut self) {
        for (_, inv) in std::mem::take(&mut self.by_id) {
            let _ = fs::remove_file(&inv.file_path);
        }
    }
}

/// Read and verify an invite file before connecting. Rejects symlinks, reparse points,
/// directories, non-owner files, and oversized content.
pub fn read_invite_file_verified(invite_file: &Path) -> Result<InviteFilePayload> {
    if invite_file.as_os_str().is_empty() {
        bail!("invite file path must not be empty");
    }
    let bytes = read_verified_owner_only_file(invite_file)
        .context("failed to read verified owner-only invite file")?;
    let payload: InviteFilePayload =
        serde_json::from_slice(&bytes).context("invalid invite file format")?;
    if payload.v != 1 || payload.invite_id.is_empty() || payload.secret.len() < 32 {
        bail!("invalid invite payload fields");
    }
    Ok(payload)
}
