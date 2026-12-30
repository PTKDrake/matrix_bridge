//! What notifies the user, which the homeserver keeps for all their devices. `m.push_rules` of the account data has it.

use matrix_sdk::ruma::{
    api::{
        client::push::{
            delete_pushrule::v3 as delete_pushrule, get_pushrules_all::v3 as get_pushrules_all,
            set_pushrule::v3 as set_pushrule,
        },
        error::ErrorKind,
    },
    push::{NewPushRule, RuleKind},
};
use serde_json::Value;

use crate::{
    BridgeClient,
    actions::soon,
    error::{Result, sdk},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushRuleKind {
    /// Before everything else.
    Override,
    /// For one room, whose ID is that of the rule.
    Room,
}

impl BridgeClient {
    /// Adds a rule, or replaces the one with its ID. `rule` has the `rule_id`, the `actions` and, for `Override`, the
    /// `conditions`. The last one added comes first among those of its kind; `after` puts it right behind another one of
    /// the user.
    pub async fn set_push_rule(
        &self,
        kind: PushRuleKind,
        rule: &Value,
        after: Option<&str>,
    ) -> Result<()> {
        let rule = rule.clone();
        let rule = match kind {
            PushRuleKind::Override => {
                NewPushRule::Override(serde_json::from_value(rule).map_err(sdk)?)
            }
            PushRuleKind::Room => NewPushRule::Room(serde_json::from_value(rule).map_err(sdk)?),
        };
        let mut request = set_pushrule::Request::new(rule);
        request.after = after.map(str::to_owned);
        let set = async || {
            let sent = self.client.send(request.clone());
            sent.with_request_config(soon()).await
        };
        let mut answer = set().await;
        if let Err(error) = &answer
            && matches!(error.client_api_error_kind(), Some(ErrorKind::NotFound))
        {
            // Tuwunel gives an account its rules when they are first asked for, and has none to change before.
            self.client
                .send(get_pushrules_all::Request::new())
                .with_request_config(soon())
                .await
                .map_err(sdk)?;
            answer = set().await;
        }
        answer.map_err(sdk)?;
        Ok(())
    }

    /// Removes a rule. One that is not there, as another device removed it, is no error.
    pub async fn remove_push_rule(&self, kind: PushRuleKind, rule_id: &str) -> Result<()> {
        let kind = match kind {
            PushRuleKind::Override => RuleKind::Override,
            PushRuleKind::Room => RuleKind::Room,
        };
        let request = delete_pushrule::Request::new(kind, rule_id.to_owned());
        match self.client.send(request).with_request_config(soon()).await {
            Ok(_) => Ok(()),
            Err(error) if matches!(error.client_api_error_kind(), Some(ErrorKind::NotFound)) => {
                Ok(())
            }
            Err(error) => Err(sdk(error)),
        }
    }
}
