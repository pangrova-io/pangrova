//! Exercise the compiled operator commands against the fixture's live user listener.
use super::{
    Arc, Channel, Command, Path, PathBuf, RootGroupAction, RootGroupIntent, SocketAddr,
    TARGET_GROUP, TrustedReadClock, bin_path, from_wire_log, hex, pki, private_file,
    read_group_status, shift, wire, wire_time,
};
use meta_protocol::group_provision_model::{
    GroupBootstrapRefresh, RootGroupOutcome, RootGroupReceipt,
};
use serde_json::{Value, json};

pub(super) struct Operator<'a> {
    dir: &'a Path,
    user: SocketAddr,
    pin: [u8; 32],
    role: &'static str,
    original: PathBuf,
}

impl<'a> Operator<'a> {
    pub(super) fn new(
        dir: &'a Path,
        user: SocketAddr,
        pin: [u8; 32],
        role: &'static str,
        intent: &RootGroupIntent,
    ) -> Self {
        // Different candidate originals can name the same operation. Preserve both files.
        let raw = intent.canonical().unwrap();
        let original = dir.join(format!(
            "{role}-intent-{}.bin",
            hex(&meta_common::digest::sha256(&raw))
        ));
        private_file(&original, &raw);
        Self {
            dir,
            user,
            pin,
            role,
            original,
        }
    }

    fn run(&self, command: &str) -> std::process::Output {
        Command::new(bin_path())
            .arg(command)
            .arg(format!("https://{}", self.user))
            .arg("127.0.0.1")
            .arg(hex(&self.pin))
            .arg(self.dir.join("ca.pem"))
            .arg(self.dir.join(format!("{}.pem", self.role)))
            .arg(self.dir.join(format!("{}.key", self.role)))
            .arg(&self.original)
            .arg("5000")
            .output()
            .expect("run meta-server root group command")
    }

    fn failure(&self, command: &str) -> String {
        let out = self.run(command);
        assert!(
            out.status.code().is_some_and(|code| code != 0),
            "{command}: {:?}",
            out.status
        );
        assert!(
            out.stdout.is_empty(),
            "{command} returned a result for a failed operation"
        );
        String::from_utf8(out.stderr).unwrap()
    }

    pub(super) fn reject(&self, command: &str) {
        let error = self.failure(command);
        assert!(
            error.contains("root group permission denied"),
            "{command}: {error}"
        );
    }

    pub(super) fn success(&self, command: &str) -> Vec<u8> {
        let out = self.run(command);
        assert!(
            out.status.success(),
            "{command}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.stdout.ends_with(b"\n"));
        assert_eq!(out.stdout.iter().filter(|&&b| b == b'\n').count(), 1);
        out.stdout
    }

    pub(super) fn check_status(&self, previous: &wire::RootGroupObservation) {
        use wire::root_group_observation::State;
        assert_eq!(previous.group_id, TARGET_GROUP);
        let raw = self.success("read-root-group");
        let status: Value = serde_json::from_slice(&raw).unwrap();
        let index = status["applied_index"].as_u64().unwrap();
        assert!(index >= previous.applied.as_ref().unwrap().index.unwrap());
        let mut expected = json!({"group_id": hex(TARGET_GROUP), "applied_index": index});
        let witness = match previous.state.as_ref().unwrap() {
            State::Absent(_) => {
                expected["state"] = json!("absent");
                None
            }
            State::Pending(v) => {
                let expires = v.expires_at.as_ref().unwrap();
                expected["authorization_sha256"] = json!(hex(&v.authorization_sha256));
                expected["expires_at_epoch_second"] = json!(expires.epoch_second.unwrap());
                expected["expires_at_nano"] = json!(expires.nano.unwrap());
                Some(("pending", &v.created, &v.manifest_sha256))
            }
            State::Qualified(v) => Some(("qualified", &v.created, &v.manifest_sha256)),
        };
        if let Some((state, created, manifest)) = witness {
            let created = from_wire_log(created.as_ref().unwrap());
            expected["state"] = json!(state);
            expected["created_term"] = json!(created.term);
            expected["created_node"] = json!(created.node_id);
            expected["created_index"] = json!(created.index);
            expected["manifest_sha256"] = json!(hex(manifest));
        }
        assert_eq!(status, expected);
    }

    pub(super) async fn refresh(
        &self,
        provision: &RootGroupIntent,
        provider: &RootGroupIntent,
        pending: &wire::RootGroupObservation,
        client: &mut wire::root_group_provision_service_client::RootGroupProvisionServiceClient<
            Channel,
        >,
        clock: &Arc<dyn TrustedReadClock>,
    ) {
        use wire::root_group_observation::State;
        let RootGroupAction::Provision(signed) = &provision.action else {
            panic!("expected original signed provision");
        };
        let Some(State::Pending(before)) = pending.state.as_ref() else {
            panic!("refresh must start from a pending group");
        };
        let manifest = &signed.manifest;
        let digest = manifest.digest().unwrap();
        assert_eq!(before.manifest_sha256, digest);
        assert_eq!(before.authorization_sha256, digest);
        assert_eq!(before.created, before.changed);
        assert_eq!(before.expires_at, Some(wire_time(manifest.expires_at)));
        let created = from_wire_log(before.created.as_ref().unwrap());
        let route = &manifest.body.root_route;
        let mut authorization = GroupBootstrapRefresh {
            original_manifest_sha256: digest,
            created,
            previous_authorization_sha256: digest,
            current_root_route: route.clone(),
            current_root_membership: manifest.root_membership,
            current_root_descriptor_sha256: manifest.root_descriptor_sha256,
            not_before: manifest.not_before,
            expires_at: shift(manifest.expires_at, 1),
            operator_key: signed.operator_key,
            signature: [0; 64],
        };
        authorization.signature =
            pki::sign_operator(self.dir, &authorization.canonical_bytes().unwrap())
                .try_into()
                .unwrap();
        let refresh = |actor: &RootGroupIntent, operation: &[u8]| RootGroupIntent {
            operation_id: operation.to_vec(),
            action: RootGroupAction::Refresh {
                group_id: TARGET_GROUP.to_vec(),
                authorization: authorization.clone(),
            },
            ..actor.clone()
        };
        let denied = refresh(provider, b"refresh-data");
        Self::new(self.dir, self.user, self.pin, "provider", &denied).reject("submit-root-group");
        // The signer is genuine and the previous authorization matches, but
        // this refresh describes a different original manifest.
        let mut mismatch = refresh(provision, b"foreign-manifest");
        let RootGroupAction::Refresh {
            authorization: foreign,
            ..
        } = &mut mismatch.action
        else {
            unreachable!()
        };
        foreign.original_manifest_sha256[0] ^= 1;
        foreign.signature = pki::sign_operator(self.dir, &foreign.canonical_bytes().unwrap())
            .try_into()
            .unwrap();
        Self::new(self.dir, self.user, self.pin, self.role, &mismatch).reject("submit-root-group");
        let intent = refresh(provision, b"refresh-data");
        let operator = Self::new(self.dir, self.user, self.pin, self.role, &intent);
        let submitted = operator.success("submit-root-group");
        assert_eq!(operator.success("resolve-root-group"), submitted);
        let renewed = read_group_status(client, route, TARGET_GROUP, clock).await;
        let Some(State::Pending(after)) = renewed.state.as_ref() else {
            panic!("refresh cannot activate a group");
        };
        assert_eq!(after.created, before.created);
        assert_eq!(after.manifest_sha256, digest);
        assert_eq!(after.expires_at, Some(wire_time(authorization.expires_at)));
        let commitment_sha256 = authorization.digest().unwrap();
        assert_eq!(after.authorization_sha256, commitment_sha256);
        let changed = from_wire_log(after.changed.as_ref().unwrap());
        assert!(created.at_or_before(changed) && created.index < changed.index);
        assert!(changed.at_or_before(from_wire_log(renewed.applied.as_ref().unwrap())));
        let receipt = RootGroupReceipt {
            operation_id: intent.operation_id.clone(),
            intent_sha256: intent.digest().unwrap(),
            absolute_deadline: intent.absolute_deadline,
            group_id: TARGET_GROUP.to_vec(),
            created,
            changed,
            commitment_sha256,
            outcome: RootGroupOutcome::Refreshed,
        };
        assert_eq!(
            submitted,
            format!("{}\n", hex(&receipt.encode(512).unwrap())).as_bytes()
        );
        operator.check_status(&renewed);

        // Only replay an already known result. A new operation cannot reuse
        // this signature against a superseded previous authorization.
        assert_eq!(operator.success("submit-root-group"), submitted);
        let stale = refresh(provision, b"reuse-previous-authorization");
        Self::new(self.dir, self.user, self.pin, self.role, &stale).reject("submit-root-group");

        // Resolve alone must distinguish a mismatched original from an unseen key.
        let altered = RootGroupIntent {
            absolute_deadline: shift(intent.absolute_deadline, -1),
            ..intent.clone()
        };
        Self::new(self.dir, self.user, self.pin, self.role, &altered).reject("resolve-root-group");
        let unseen = RootGroupIntent {
            operation_id: b"unseen-refresh".to_vec(),
            ..intent
        };
        let error = Self::new(self.dir, self.user, self.pin, self.role, &unseen)
            .failure("resolve-root-group");
        assert!(
            error.contains("original root group operation not observed at the applied cut, never reissue automatically"),
            "resolve-root-group: {error}"
        );
        assert_eq!(operator.success("resolve-root-group"), submitted);
        let stable = read_group_status(client, route, TARGET_GROUP, clock).await;
        assert_eq!(stable.state, renewed.state);
        self.check_status(&stable);
    }
}

// Reconstruct the complete canonical receipt from the independent status RPC,
// original signed manifest and command. A subsequent activation has its own cut.
pub(super) fn check_receipt(
    submitted: &[u8],
    rpc: &wire::RootGroupMutationReceipt,
    original: &RootGroupIntent,
) {
    let RootGroupAction::Provision(signed) = &original.action else {
        panic!("expected signed provision");
    };
    let receipt = RootGroupReceipt {
        operation_id: original.operation_id.clone(),
        intent_sha256: original.digest().unwrap(),
        absolute_deadline: original.absolute_deadline,
        group_id: TARGET_GROUP.to_vec(),
        created: from_wire_log(rpc.created.as_ref().unwrap()),
        changed: from_wire_log(rpc.changed.as_ref().unwrap()),
        commitment_sha256: signed.manifest.digest().unwrap(),
        outcome: RootGroupOutcome::Provisioned,
    };
    assert_eq!(receipt.created, receipt.changed);
    assert_eq!(rpc.operation_id, receipt.operation_id);
    assert_eq!(rpc.intent_sha256, receipt.intent_sha256);
    assert_eq!(
        rpc.original_deadline,
        Some(wire_time(receipt.absolute_deadline))
    );
    assert_eq!(rpc.group_id, receipt.group_id);
    assert_eq!(rpc.commitment_sha256, receipt.commitment_sha256);
    let expected = format!("{}\n", hex(&receipt.encode(512).unwrap()));
    assert_eq!(submitted, expected.as_bytes());
}
