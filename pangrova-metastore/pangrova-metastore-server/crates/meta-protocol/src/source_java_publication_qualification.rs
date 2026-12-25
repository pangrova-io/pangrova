//! Independent reciprocal vectors from the original Java managed source producer.
use crate::{
    command_model::{InstantValue,MetaScopeRoute},
    root_directory_model::{EXECUTION_OWNER_SCOPE,SECURITY_SOURCE_PUBLICATION_SCOPE},
    source_acl_model::TableIdentity,
    source_prepare_model::{SourcePrepareAction,SourcePrepareIntent},
    source_publication_model::{SourceAcceptIntent,SourceAuthorityCommand,SourceIdentity,SourceIntent,test_transport_actor},
    source_stage_model::{OriginalStageIssue,StageWorker},
    source_stage_state::{SourceStageAction,SourceStageIntent},
    worker_model::{WorkerFence,WorkerIdentity},
};
use sha2::{Digest,Sha256};

fn hex(v:&[u8])->String { v.iter().map(|b|format!("{b:02x}")).collect() }
fn sha(v:&[u8])->String { hex(&Sha256::digest(v)) }
fn at(epoch_second:i64)->InstantValue { InstantValue{epoch_second,nano:0} }

#[test]
fn original_java_source_preparation_acceptance_and_stage_vectors(){
    let source=SourceIdentity{table:TableIdentity{tenant:"tenant".into(),catalog:"lake".into(),schema:"raw".into(),table:"events".into()},
        table_id:"table-id".into(),dataset_uri:"s3://bucket/dataset".into(),generation:1,deployment_incarnation:"deployment".into(),
        deployment_revision:7,exact_storage_scope_sha256:[0xaa;32]};
    let write=SourcePrepareIntent{source:source.clone(),execution_scope_id:EXECUTION_OWNER_SCOPE.to_vec(),
        execution_id:"query".into(),principal:"writer".into(),owner_id:"coord".into(),owner_incarnation:"inc".into(),
        fence:5,coordinator_enrollment_revision:6,coordinator_certificate_sha256:[4;32],fingerprint:[5;32],
        expected_base_head_revision:8,expected_base_version:9,exact_elected_journal_sha256:[6;32],action:SourcePrepareAction::Allocate};
    let seal=SourcePrepareIntent{action:SourcePrepareAction::Seal{selected_stage_sha256:[0x0b;32]},..write.clone()};
    let allocation_op=write.operation_id().unwrap();let seal_op=seal.operation_id().unwrap();
    let accept=SourceAcceptIntent{source,execution_scope_id:EXECUTION_OWNER_SCOPE.to_vec(),execution_id:"query".into(),
        principal:"writer".into(),owner_id:"coord".into(),owner_incarnation:"inc".into(),fence:5,
        coordinator_certificate_sha256:[4;32],coordinator_enrollment_revision:6,fingerprint:[5;32],
        authorization_receipt_sha256:[7;32],elected_fragments_sha256:[8;32],seal_receipt_sha256:[9;32],
        candidate_sha256:[0x0a;32],expected_base_head_revision:8,expected_base_version:9};
    let stage=|action|SourceIntent::Stage(SourceStageIntent{write:write.clone(),accepted_actor_certificate_sha256:[4;32],action});
    let mut start=Sha256::new();start.update(b"PANGROVA-META-ORIGINAL-STAGE-START-V17\0");start.update([5;32]);
    start.update(2u16.to_be_bytes());start.update(b"start");
    let issue=OriginalStageIssue{allocation_sha256:[0x0c;32],signed_release_sha256:[0x0d;32],request_sha256:[0x0e;32],
        producer:StageWorker{fence:WorkerFence{identity:WorkerIdentity{worker_id:"worker".into(),
        admission_domain_id:"10101010-1010-1010-1010-101010101010".into(),incarnation_id:"11111111-1111-1111-1111-111111111111".into()},
        generation:1,token:2},certificate_sha256:[0x12;32],enrollment_revision:3,registration_revision:4},invocation_id:"invocation".into(),
        transaction_uuid:[0x13;16],timestamp_nanos:100,stage_bytes:1024,metadata_bytes:65536};
    let vectors=[
        (SourceIntent::Prepare(write.clone()),allocation_op,28,301,
        "ed97e9c08ac50732a15b0b8653d4eb14118172d76101e934124f0e12d8a94a00",
        "55a1e4d3c2e2dae63bebf4f6cabeccc08ce93973ee3d72189ce3ab984f1ff1e4",
        "c4a9796e154cefedcb3d5488497ca9e4bb7908edc38581ff01993ae58449f958"),
        (SourceIntent::Prepare(seal),seal_op,28,333,
        "236fa353454bcd87656cee82e169e9aeb7aaea3a48890572f0a4549841816a70",
        "ea517dae63340f66c530d5f2bbd1aadf40d086dc2f5e56484204db131081dd21",
        "53109fd9d48d61c493c8487fb097017956235435374ad495ea9336ec820aed39"),
        (SourceIntent::Accept(accept),b"accept".to_vec(),22,396,
        "ef82cffba924b23bab1f62439e43036a485a669a114f662cb386fe79d3f808f9",
        "616363657074","21037322775f10fd7ffb12b1eee1b0689f3d88e520df01bf2023e000f1587823"),
        (stage(SourceStageAction::Start{ordinal:2,original_start_sha256:start.finalize().into()}),b"start".to_vec(),29,368,
        "79e0d2bebf0b36e4175e35b7e3e8f70518232e2db0b588038d7cf67578b55054",
        "7374617274","2374804efcd8223c4eacca266b28b654a73c53afc0df87d285606a5a8c457623"),
        (stage(SourceStageAction::FrameStart),b"frame-start".to_vec(),29,334,
        "77439952853056f007238658f425c2feacedfce85f50eecede4bc08ba90f07fd",
        "6672616d652d7374617274","8e660c4d390ccdbf524cb3ca5d0e145b8016799205d17ec2079167472ca6f3e3"),
        (stage(SourceStageAction::Issue(issue)),b"issue".to_vec(),29,630,
        "fe108913e9645c5b91c64747752badf54837916f61496739b6d2384859e714a9",
        "6973737565","acd1a13748f361de574edbcc279109f098b2bba5fee2c5069128e3d7aa5354fc")];
    for (intent,operation_id,tag,bytes,body_sha,op_sha,intent_sha) in vectors{
        let raw=intent.encode_body().unwrap();assert_eq!(raw.len(),bytes);assert_eq!(sha(&raw),body_sha);
        assert_eq!(hex(&operation_id),op_sha);assert_eq!(SourceIntent::decode_body(tag,&raw).unwrap(),intent);
        let route=MetaScopeRoute{cluster_incarnation:b"cluster".to_vec(),group_id:b"group".to_vec(),
            scope_id:SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),owner_epoch:1,directory_revision:1,authority_epoch:2};
        let transport_actor=test_transport_actor(&intent,&route);
        let command=SourceAuthorityCommand{route,operation_id,absolute_deadline:at(20),intent,transport_actor,
            intent_sha256:[0;32],observed_at:at(10),activation_version:1,archive_evidence:None};
        assert_eq!(command.discriminator(),tag);assert_eq!(hex(&command.digest().unwrap()),intent_sha);
        let mut trailing=raw;trailing.push(0);assert!(SourceIntent::decode_body(tag,&trailing).is_err());
    }
}

#[test]
fn original_java_source_task_and_frame_vectors(){
    use crate::immutable_root_ref::{ImmutableObjectRef,ImmutableObjectTarget,ObjectProvider};
    use crate::source_task_model::{OriginalTaskOwner,OriginalSourceTaskPlan,OriginalSourceTask,OriginalTaskTerminal,
        SourceTaskIntent,SourceTaskAction,SourceTaskFrameIntent,TaskFrameRole,TaskFrameAction};
    let source=SourceIdentity{table:TableIdentity{tenant:"tenant".into(),catalog:"lake".into(),schema:"raw".into(),table:"events".into()},
        table_id:"table-id".into(),dataset_uri:"s3://bucket/dataset".into(),generation:1,deployment_incarnation:"deployment".into(),
        deployment_revision:7,exact_storage_scope_sha256:[0xaa;32]};
    let owner=OriginalTaskOwner{source,execution_scope:EXECUTION_OWNER_SCOPE.to_vec(),execution:"query".into(),principal:"writer".into(),
        owner:"coord".into(),owner_incarnation:"inc".into(),fence:5,coordinator_certificate_sha256:[4;32],coordinator_enrollment_revision:6,
        query_admission_sha256:[0x14;32],authorization_receipt_sha256:[0x15;32],base_head_revision:8,base_version:9,base_schema_sha256:[0x16;32]};
    let object=|key:&str,version:&str,size_bytes:i64,content:u8|ImmutableObjectRef{provider:ObjectProvider::S3,scope_sha256:[0x18;32],
        object_key:key.into(),version_id:version.into(),size_bytes,content_sha256:[content;32]};
    let plan=OriginalSourceTaskPlan{authority:owner.clone(),logical_allocation_sha256:[0x17;32],
        original_write_binding:object("frames/logical","v1",64,0x19),partitions:vec![(0,1)]};
    assert_eq!(hex(&plan.commitment().unwrap()),"874b2146bc475f52d06d18cb7d26086c5f279559c75b0a16bd5dc8eb56a38316");
    let request=object("frames/request","v2",128,0x1e);
    let task=OriginalSourceTask{execution:"query".into(),task_id:"task".into(),stage:0,partition:1,plan_sha256:plan.commitment().unwrap(),
        worker:StageWorker{fence:WorkerFence{identity:WorkerIdentity{worker_id:"worker".into(),
            admission_domain_id:"10101010-1010-1010-1010-101010101010".into(),incarnation_id:"11111111-1111-1111-1111-111111111111".into()},
            generation:1,token:2},certificate_sha256:[0x12;32],enrollment_revision:3,registration_revision:4},
        admission_seal_sha256:[0x1a;32],attempt_sha256:[0x1b;32],issued_task_sha256:[0x1c;32],physical_inventory_sha256:[0x1d;32],
        exact_request:request.clone(),deadline_epoch_ms:19000,terminal:None};
    let terminal=OriginalTaskTerminal{report_sequence:1,report_sha256:[0x1f;32],winner:object("frames/winner","v3",256,0x20),
        rows:2,bytes:128,objects:1};
    let command=|action,actor|SourceIntent::Task(SourceTaskIntent{plan:plan.clone(),accepted_actor_certificate_sha256:[actor;32],action});
    let role=TaskFrameRole::Request{stage:0,partition:1,task:"task".into()};
    let frame=|action|SourceIntent::TaskFrame(SourceTaskFrameIntent{owner:owner.clone(),role:role.clone(),
        accepted_actor_certificate_sha256:[4;32],action});
    let target=ImmutableObjectTarget{provider:ObjectProvider::S3,scope_sha256:[0x18;32],object_key:"frames/request".into(),
        size_bytes:128,content_sha256:[0x1e;32]};
    let vectors=[
        (command(SourceTaskAction::FreezePlan,4),"freeze",501,"49625849e853ab89ca3becf06acf58bcab9338e5d7a45137c99682a24193c81b","21020cbed28cd641d21ca04be0ade3b636f9bbbc644550648e9a92084b091d14"),
        (command(SourceTaskAction::Issue{task},4),"issue",932,"976c262cf5245b643d17e36e75f2f505055cc7bf050be39cc5c1d8fed3e6b90b","ebad1f554990945dbf178912e935b755f05a5b36c490811949468a0b3cc84d60"),
        (command(SourceTaskAction::Finish{task_id:"task".into(),terminal},0x12),"finish",659,"1fa324cfc850efa92aff225d125b41dfb061677378b7dec36aa32e12ae99aa1a","47705c0a07c1a4968b1cb17b01a3ad3e7c68764b491b68bc164efca665a6caad"),
        (command(SourceTaskAction::Elect{fingerprint:[5;32]},4),"elect",533,"0219b00b475d14758461f44dab03ca332f1862a4f8a134d4ebd7a5e80e2eab67","f0b707e10e964c88419ad48a7af390ef889e9cad8b88423885f9a3a3917d8ced"),
        (frame(TaskFrameAction::Reserve{target}),"reserve",470,"ebfbd7f3a13bfde6818b8cb9c26318e4667925b4d7d88c0c8c6ff3fc981c45ca","58b429d803ce9ca60a66d95e6607590d3b93a362dc9fe344ea1f4ebd618938c9"),
        (frame(TaskFrameAction::Start),"start",381,"968787054772e4d709876d7c7af63fa0da07d35c5859e7cc9d71e100b938999e","11e545ccdaa668dcb38e6c884af6d0007046c31ed9874cc5752cb900c862268a"),
        (frame(TaskFrameAction::Ack{start_sha256:[0x21;32],revision:request.clone()}),"ack",506,"47ed38eca7242e8d9a3365e15a7b13abc064cee4774e474a35012c089d8905f0","bb4996ac0ceac029c65eade29a1f1d97e1999c6c43e2e5bda8b86798b17745b6"),
        (frame(TaskFrameAction::Verify{start_sha256:[0x21;32],revision:request}),"verify",506,"e3980df00bef6a72babe1d862b500df29fa742c25bd644f23ed41515b006e413","1c638a2553a451bb2a9efec1b3ccf5f3dd9d8096b244804c554695d7c47ff17d")];
    for (intent,operation,bytes,body_sha,intent_sha) in vectors{
        let raw=intent.encode_body().unwrap();assert_eq!(raw.len(),bytes);assert_eq!(sha(&raw),body_sha);
        assert_eq!(SourceIntent::decode_body(30,&raw).unwrap(),intent);
        let route=MetaScopeRoute{cluster_incarnation:b"cluster".to_vec(),group_id:b"group".to_vec(),
            scope_id:SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),owner_epoch:1,directory_revision:1,authority_epoch:2};
        let transport_actor=test_transport_actor(&intent,&route);
        let command=SourceAuthorityCommand{route,operation_id:operation.as_bytes().to_vec(),absolute_deadline:at(20),intent,transport_actor,
            intent_sha256:[0;32],observed_at:at(10),activation_version:1,archive_evidence:None};
        assert_eq!(command.discriminator(),30);assert_eq!(hex(&command.digest().unwrap()),intent_sha);
        let mut trailing=raw;trailing.push(0);assert!(SourceIntent::decode_body(30,&trailing).is_err());
    }
}
