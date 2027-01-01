// SPDX-License-Identifier: Apache-2.0
use super::*;

fn admission() -> Run {
    Run {
        run: [2; 16],
        table: [1; 16],
        operation: 0,
        started: 1_700_000_000_000_000,
        actor: "reader".into(),
        mode: "MANUAL".into(),
        before: "v1".into(),
        details: BTreeMap::from([
            ("maintenance_tenant".into(), "tenant".into()),
            ("lease_epoch".into(), "7".into()),
        ]),
        worker: false,
        tenant: "tenant".into(),
        epoch: 7,
        previous: ZERO,
        terminal: None,
    }
}

#[test]
fn table_maintenance_matches_coordinator_receipt_and_preserves_admission() {
    let mut run = admission();
    // Same vector as MaintenanceRecordsTest in the Coordinator.
    let digest = sha256(&run.admission().unwrap());
    assert_eq!(
        digest,
        [
            0x5e, 0x8a, 0x26, 0x6f, 0x24, 0x02, 0xa8, 0x64, 0x6d, 0x32, 0x8c, 0x9d, 0x7a, 0x0e,
            0x3d, 0xbe, 0x1a, 0x88, 0x27, 0x1c, 0xed, 0xc4, 0xbc, 0x59, 0xab, 0xbb, 0xed, 0x5d,
            0x0e, 0xf5, 0x71, 0x89,
        ]
    );
    let mut details = run.details.clone();
    details.insert("summary".into(), "完成".into());
    run.terminal = Some(Terminal {
        state: 1,
        time: run.started + 1_000_000,
        after: "v2".into(),
        details,
    });
    let cell = Cell::Run(Box::new(run.clone()));
    let mut raw = Vec::new();
    cell.append(&mut raw).unwrap();
    let mut r = Cursor::new(&raw);
    assert_eq!(Cell::read(&mut r).unwrap(), cell);
    r.finish().unwrap();
    run.terminal.as_mut().unwrap().details.clear();
    assert!(Cell::Run(Box::new(run)).append(&mut Vec::new()).is_err());
}
