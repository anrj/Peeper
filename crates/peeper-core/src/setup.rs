//! First-run sign-in and device verification (`/v1/app/setup/*`).
//!
//! Beeper Server has no window to approve OAuth requests, so this is how it gets a token:
//!
//! 1. Sign in: [`setup_start`] → [`setup_send_email`] → [`setup_submit_code`].
//!    The last step returns the account token; use it with [`BeeperClient::with_token`].
//! 2. Verify the new device: [`setup_request_verification`], then accept on another
//!    device and compare emojis. Once the server reports `SasReady`, call
//!    [`setup_sas_confirm`]. Without another device, use [`setup_verify_recovery_key`].
//!
//! Another device may start the verification instead; find it with
//! [`setup_verifications`] and [`setup_verification_accept`] it.
//!
//! Progress is also pushed live as `app.state.updated` / `verification.updated` events.
//!
//! [`setup_start`]: BeeperClient::setup_start
//! [`setup_send_email`]: BeeperClient::setup_send_email
//! [`setup_submit_code`]: BeeperClient::setup_submit_code
//! [`setup_request_verification`]: BeeperClient::setup_request_verification
//! [`setup_sas_confirm`]: BeeperClient::setup_sas_confirm
//! [`setup_verify_recovery_key`]: BeeperClient::setup_verify_recovery_key
//! [`setup_verifications`]: BeeperClient::setup_verifications
//! [`setup_verification_accept`]: BeeperClient::setup_verification_accept

use reqwest::Method;
use serde_json::json;

use crate::client::BeeperClient;
use crate::error::Result;
use crate::model::{
    AppState, SetupStart, SignInResult, Verification, VerificationList, VerificationUpdate,
};

impl BeeperClient {
    /// `GET /v1/app/setup`: where setup stands (`NeedsLogin` … `Ready`).
    pub async fn setup_state(&self) -> Result<AppState> {
        self.get(&["app", "setup"]).await
    }

    /// `POST /v1/app/setup/start`
    pub async fn setup_start(&self) -> Result<SetupStart> {
        self.json(self.request(Method::POST, &["app", "setup", "start"])?)
            .await
    }

    /// `POST /v1/app/setup/email`: Beeper emails a one-time code.
    pub async fn setup_send_email(&self, setup_request_id: &str, email: &str) -> Result<()> {
        let body = json!({ "setupRequestID": setup_request_id, "email": email });
        self.post_ignoring_body(&["app", "setup", "email"], &body)
            .await
    }

    /// `POST /v1/app/setup/response`: finishes sign-in with the emailed code.
    pub async fn setup_submit_code(
        &self,
        setup_request_id: &str,
        code: &str,
    ) -> Result<SignInResult> {
        let body = json!({ "setupRequestID": setup_request_id, "response": code });
        self.post(&["app", "setup", "response"], &body).await
    }

    /// `POST /v1/app/setup/verifications`: asks your other devices to verify this one.
    pub async fn setup_request_verification(&self) -> Result<VerificationUpdate> {
        let body = json!({ "purpose": "login" });
        self.post(&["app", "setup", "verifications"], &body).await
    }

    /// `GET /v1/app/setup/verifications`: open verifications, incoming and outgoing.
    pub async fn setup_verifications(&self) -> Result<Vec<Verification>> {
        let list: VerificationList = self.get(&["app", "setup", "verifications"]).await?;
        Ok(list.items)
    }

    /// `GET /v1/app/setup/verifications/{id}`
    pub async fn setup_verification(&self, verification_id: &str) -> Result<VerificationUpdate> {
        self.get(&["app", "setup", "verifications", verification_id])
            .await
    }

    /// `POST /v1/app/setup/verifications/{id}/accept`: accepts one another device started.
    pub async fn setup_verification_accept(
        &self,
        verification_id: &str,
    ) -> Result<VerificationUpdate> {
        let path = ["app", "setup", "verifications", verification_id, "accept"];
        self.json(self.request(Method::POST, &path)?).await
    }

    /// `POST /v1/app/setup/verifications/{id}/cancel`
    pub async fn setup_verification_cancel(
        &self,
        verification_id: &str,
    ) -> Result<VerificationUpdate> {
        let path = ["app", "setup", "verifications", verification_id, "cancel"];
        self.post(&path, &json!({})).await
    }

    /// `POST /v1/app/setup/verifications/{id}/sas/start`: starts the emoji comparison
    /// from this side. Not needed when the other device starts it.
    ///
    /// If the other device starts SAS right before this call lands (e.g. Beeper
    /// Mobile starts SAS immediately on approve), the server returns a 500
    /// `not in ready state` error; treat that as already started and keep
    /// waiting for `sas.confirm`.
    pub async fn setup_sas_start(&self, verification_id: &str) -> Result<VerificationUpdate> {
        let path = [
            "app",
            "setup",
            "verifications",
            verification_id,
            "sas",
            "start",
        ];
        self.json(self.request(Method::POST, &path)?).await
    }

    /// `POST /v1/app/setup/verifications/{id}/sas/confirm`: the emojis match.
    pub async fn setup_sas_confirm(&self, verification_id: &str) -> Result<VerificationUpdate> {
        let path = [
            "app",
            "setup",
            "verifications",
            verification_id,
            "sas",
            "confirm",
        ];
        self.json(self.request(Method::POST, &path)?).await
    }

    /// `POST /v1/app/setup/verification/recovery-key`: verifies with the recovery key instead.
    pub async fn setup_verify_recovery_key(&self, recovery_key: &str) -> Result<AppState> {
        let body = json!({ "recoveryKey": recovery_key });
        let update: VerificationUpdate = self
            .post(&["app", "setup", "verification", "recovery-key"], &body)
            .await?;
        Ok(update.session)
    }
}
