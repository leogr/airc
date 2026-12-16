use super::{State, UploadRefusal};
use crate::{
    attachments::{STAGED_PER_ACCOUNT, valid_name},
    config::token_hash_bytes,
    protocol::Message,
    server::http::{ActiveUploads, UploadAction},
    store::{Location, StageRefusal, UploadBinding},
    upload::{
        BeginReply, Outcome, Preparation, REPLACED, Receipt, Reservation, Scope, canonical_uuid,
        valid_digest,
    },
};
use anyhow::{Context, Result, ensure};
use serde_json::Value;

fn refusal(status: u16, code: &'static str, reason: &'static str) -> anyhow::Error {
    UploadRefusal {
        status,
        code,
        reason,
    }
    .into()
}

impl State {
    pub(super) fn handle_upload(
        &mut self,
        scope: Scope,
        credential: &str,
        action: UploadAction,
    ) -> Result<Value> {
        self.upload_credential(&scope, credential)?;
        match action {
            UploadAction::Begin(request, active) => Ok(serde_json::to_value(
                self.begin_upload(scope, &request, &active)?,
            )?),
            UploadAction::Put(key, data, _active) => {
                let receipt = self.put_upload_inner(scope, key, &data, true)?;
                Ok(serde_json::to_value(receipt)?)
            }
            UploadAction::Resolve(key) => {
                Ok(serde_json::to_value(self.resolve_upload(scope, key)?)?)
            }
        }
    }

    fn upload_credential(&self, scope: &Scope, credential: &str) -> Result<()> {
        if !self.has_credential(&scope.account, credential) {
            return Err(refusal(401, "unauthorized", "Authentication required"));
        }
        Ok(())
    }

    pub(super) fn admit_put(
        &self,
        scope: &Scope,
        credential: &str,
        key: &Reservation,
    ) -> Result<()> {
        self.upload_credential(scope, credential)?;
        ensure!(
            key.store == self.store.upload_store,
            "upload store mismatch"
        );
        let row = self.store.upload_row(&scope.account, key)?;
        if let Some(row) = &row {
            ensure!(row.matches(scope, key), "upload scope mismatch");
        }
        let current = self.upload_channel(
            scope,
            row.as_ref().map(|r| r.incarnation.as_str()),
            "not-found",
        )?;
        self.upload_speaker(scope)?;
        let Some(row) = row else {
            return Err(refusal(
                409,
                "closed-upload",
                "Upload reservation is closed",
            ));
        };
        ensure!(
            current == key.incarnation && matches!(row.location, Location::Open),
            "upload is no longer open"
        );
        Ok(())
    }

    fn upload_channel(
        &self,
        scope: &Scope,
        incarnation: Option<&str>,
        replaced_code: &'static str,
    ) -> Result<String> {
        // Only a previously verified owned row supplies an incarnation here.
        // Missing configuration and archive can both be reversible.
        let lifecycle = self.store.channel_status(&scope.channel)?;
        if let Some(access) = self.access.get(&scope.channel) {
            crate::store::FatalAccessState::check_identity(
                &scope.channel,
                &access.incarnation,
                lifecycle.as_ref(),
            )?;
        }
        if let Some(expected) = incarnation
            && lifecycle
                .as_ref()
                .is_none_or(|(id, state)| id != expected || state == "purged")
        {
            return Err(refusal(404, replaced_code, REPLACED));
        }
        if !self.may_read(&scope.account, &scope.channel)
            || !self.channels.contains_key(&scope.channel)
        {
            return Err(refusal(404, "not-found", "No such channel"));
        }
        Ok(self.access[&scope.channel].incarnation.clone())
    }

    fn upload_speaker(&self, scope: &Scope) -> Result<u64> {
        self.channels[&scope.channel]
            .members
            .keys()
            .copied()
            .find(|id| {
                self.clients[id].account.as_deref() == Some(scope.account.as_str())
                    && self.may_speak(*id, &scope.channel)
            })
            .ok_or_else(|| {
                refusal(
                    403,
                    "unavailable",
                    "Upload unavailable; join with speaking permission",
                )
            })
    }

    fn begin_upload(
        &mut self,
        scope: Scope,
        request: &Preparation,
        active: &ActiveUploads,
    ) -> Result<BeginReply> {
        let config = self
            .config
            .artifacts
            .as_ref()
            .context("artifacts disabled")?;
        let incarnation = self.upload_channel(&scope, None, "not-found")?;
        self.upload_speaker(&scope)?;
        if !canonical_uuid(&request.upload) || !valid_digest(&request.sha256) {
            return Err(refusal(400, "metadata", "Invalid upload metadata"));
        }
        if !valid_name(&request.filename) {
            return Err(refusal(400, "filename", "Invalid filename"));
        }
        if request.bytes > config.max_bytes {
            return Err(refusal(413, "too-large", "Artifact too large"));
        }
        let reservation = self
            .store
            .reserve_upload(&scope, request, incarnation, &active.snapshot())?
            .ok_or_else(|| refusal(503, "busy", "Uploads are busy; try later"))?;
        Ok(BeginReply { reservation, scope })
    }

    #[cfg(test)]
    pub(super) fn put_upload(
        &mut self,
        scope: Scope,
        key: Reservation,
        data: &[u8],
    ) -> Result<Receipt> {
        self.put_upload_inner(scope, key, data, false)
    }

    fn put_upload_inner(
        &mut self,
        scope: Scope,
        key: Reservation,
        data: &[u8],
        admitted: bool,
    ) -> Result<Receipt> {
        ensure!(
            key.store == self.store.upload_store,
            "upload store mismatch"
        );
        let row = self.store.upload_row(&scope.account, &key)?;
        if let Some(row) = &row {
            ensure!(row.matches(&scope, &key), "upload scope mismatch");
        }
        let incarnation = (admitted || row.is_some()).then_some(key.incarnation.as_str());
        let current = self.upload_channel(&scope, incarnation, "not-found")?;
        let sender = self.upload_speaker(&scope)?;
        let Some(row) = row else {
            return Err(refusal(
                409,
                "closed-upload",
                "Upload reservation is closed",
            ));
        };
        ensure!(
            current == key.incarnation && matches!(row.location, Location::Open),
            "upload is no longer open"
        );
        let config = self
            .config
            .artifacts
            .as_ref()
            .context("artifacts disabled")?;
        if data.len() > config.max_bytes {
            return Err(refusal(413, "too-large", "Artifact too large"));
        }
        let digest = token_hash_bytes(data);
        if data.len() != row.bytes || digest != row.sha256 {
            return Err(refusal(
                400,
                "input-mismatch",
                "Upload size or SHA-256 does not match the reservation",
            ));
        }
        let url = (!scope.staged).then(|| {
            format!(
                "{}/v1/artifacts/{}",
                config.public_url.trim_end_matches('/'),
                key.artifact
            )
        });
        let binding = UploadBinding {
            scope: &scope,
            key: &key,
            sha256: &digest,
            url: url.as_deref(),
        };
        let msgid = if let Some(url) = &url {
            let channel = &self.channels[&scope.channel];
            let mut message = Message::new(
                "PRIVMSG",
                [
                    &channel.name,
                    &format!("Artifact {} ({} bytes): {url}", row.filename, data.len()),
                ],
            );
            message.prefix = Some(self.prefix(sender));
            message.tags.insert("account".into(), scope.account.clone());
            message
                .tags
                .insert("airc-artifact".into(), key.artifact.clone());
            message
                .tags
                .insert("airc-artifact-name".into(), row.filename.clone());
            message
                .tags
                .insert("airc-artifact-bytes".into(), data.len().to_string());
            message
                .tags
                .insert("airc-artifact-sha256".into(), digest.clone());
            message.encode()?;
            let peers = channel.members.keys().copied().collect::<Vec<_>>();
            let pruned = self.store.append_upload(
                &mut message,
                (&row.filename, data, config.per_channel),
                &binding,
            )?;
            let msgid = message.tags["msgid"].clone();
            self.invalidate_pins(pruned);
            self.broadcast(peers, message);
            Some(msgid)
        } else {
            match self.store.stage_upload(
                &row.filename,
                data,
                config.max_bytes * STAGED_PER_ACCOUNT,
                &binding,
            )? {
                Ok(()) => {}
                Err(StageRefusal::Account) => {
                    return Err(refusal(
                        409,
                        "staging-quota",
                        "staging quota exceeded for this account",
                    ));
                }
                Err(StageRefusal::Server) => {
                    return Err(refusal(
                        503,
                        "staging-capacity",
                        "staging capacity exhausted; try later",
                    ));
                }
            }
            None
        };
        let outcome = Outcome::Stored {
            id: key.artifact.clone(),
            bytes: data.len(),
            sha256: digest,
            url,
            msgid,
            staged: scope.staged.then_some(true),
        };
        Ok(Receipt::new(key, scope, outcome))
    }

    fn resolve_upload(&mut self, scope: Scope, key: Reservation) -> Result<Receipt> {
        ensure!(
            key.store == self.store.upload_store,
            "upload store mismatch"
        );
        if let Some(row) = self.store.upload_row(&scope.account, &key)? {
            ensure!(row.matches(&scope, &key), "upload receipt binding mismatch");
            self.upload_channel(&scope, Some(&row.incarnation), "channel-replaced")?;
        }
        let outcome = self.store.resolve_upload(&scope, &key)?;
        Ok(Receipt::new(key, scope, outcome))
    }

    #[cfg(test)]
    pub(super) fn test_begin(
        &mut self,
        account: &str,
        channel: &str,
        staged: bool,
        data: &[u8],
    ) -> Result<(Scope, Reservation)> {
        let scope = Scope {
            account: account.into(),
            channel: channel.into(),
            staged,
        };
        let request = Preparation {
            upload: uuid::Uuid::new_v4().to_string(),
            filename: "file.png".into(),
            bytes: data.len(),
            sha256: token_hash_bytes(data),
        };
        let reply = self.begin_upload(scope, &request, &ActiveUploads::default())?;
        Ok((reply.scope, reply.reservation))
    }

    #[cfg(test)]
    pub(super) fn test_upload(
        &mut self,
        account: &str,
        channel: &str,
        staged: bool,
        data: &[u8],
    ) -> Result<Receipt> {
        let (scope, key) = self.test_begin(account, channel, staged, data)?;
        self.put_upload(scope, key, data)
    }
}
