//! Only the currently enrolled original Coordinator may approve a task.
//! The verified leaf hash is checked against the selected journal and enrollment.
use super::{InstantValue, WorkerExecutionProofIntent};
use meta_state_machine::source::ReadTaskApproval;
use rustls::{
    crypto::{verify_tls13_signature, CryptoProvider},
    internal::msgs::codec::Codec,
    pki_types::CertificateDer,
    DigitallySignedStruct, SignatureScheme,
};
use sha2::{Digest, Sha256};

/// The service re-encodes its validated root route through the generated protobuf.
pub struct SignedReadTaskApproval {
    pub canonical_root_route: Vec<u8>,
    pub raw: Vec<u8>,
}

impl SignedReadTaskApproval {
    pub const MAX_BYTES: usize = 3072;
    const ICEBERG: &[u8] = b"\xffICE";

    const PROJECTED: &[u8]=b"\xffIPR";
    const NATIVE_TEXT:&[u8]=b"\xffITX";
    const NATIVE_ANN: &[u8] = b"\xffIAN";
    const INDEXED: &[u8] = b"\xffISC";

    const QUALITY: &[u8] = b"\xffQUA";

    const MATERIALIZATION: &[u8] = b"\xffMAT";
    const MATERIALIZATION_EMPTY: &[u8] = b"\xffMAE";
    const MATERIALIZATION_NATIVE:&[u8]=b"\xffMNF";
    const MATERIALIZATION_DEPENDENCY:&[u8]=b"\xffMDW";
    const MATERIALIZATION_INTERVAL:&[u8]=b"\xffMIV";

    const MATERIALIZATION_READER: &[u8] = b"\xffMRD";

    pub fn is_materialization_reader(&self) -> bool {
        self.raw.starts_with(Self::MATERIALIZATION_READER)
    }

    const GENERATION: &[u8] = b"\xffGEN";

    pub fn is_generation(&self) -> bool {
        self.raw.starts_with(Self::GENERATION)
    }

    const REMOTE_SHUFFLE: &[u8] = b"\xffSHF";

    pub fn is_remote_shuffle(&self) -> bool {
        self.raw.starts_with(Self::REMOTE_SHUFFLE)
    }

    const ICEBERG_CDC: &[u8] = b"\xffCDC";
    pub fn is_iceberg_cdc(&self) -> bool {
        self.raw.starts_with(Self::ICEBERG_CDC)
    }

    const LANCE_ORDINARY: &[u8] = b"\xffLOR";
    pub fn is_lance_ordinary(&self) -> bool {
        self.raw.starts_with(Self::LANCE_ORDINARY)
    }
    const REALTIME_EVENT: &[u8] = b"\xffEVT";

    pub fn is_realtime_event(&self) -> bool {
        self.raw.starts_with(Self::REALTIME_EVENT)
    }

    pub fn is_materialization(&self) -> bool {
        self.raw.starts_with(Self::MATERIALIZATION)||self.raw.starts_with(Self::MATERIALIZATION_EMPTY)
            || self.raw.starts_with(Self::MATERIALIZATION_NATIVE)||self.raw.starts_with(Self::MATERIALIZATION_DEPENDENCY)
            ||self.raw.starts_with(Self::MATERIALIZATION_INTERVAL)
    }

    const INSERT: &[u8] = b"\xffIWR";

    const QUALITY_LANCE: &[u8] = b"\xffLQR";
    pub fn is_lance_quality(&self)->bool{self.raw.starts_with(Self::QUALITY_LANCE)}
    const SCALAR_LANCE: &[u8] = b"\xffLSR";
    pub fn is_ordinary_scalar(&self)->bool{self.raw.starts_with(Self::SCALAR_LANCE)}
    pub fn is_dataset_snapshot(&self)->bool{self.raw.starts_with(meta_protocol::source::training::ordinary::scan::MARKER)}
    pub fn is_dataset_flight(&self) -> bool {
        self.raw.starts_with(meta_protocol::source::lance::dataset_flight::MARKER)
    }

    const PROTECTED_LANCE: &[u8] = b"\xffLPR";

    pub fn is_protected_lance(&self) -> bool {
        self.raw.starts_with(Self::PROTECTED_LANCE)
    }

    const EXTERNAL_LANCE: &[u8] = b"\xffLXR";

    pub fn is_external_lance(&self) -> bool {
        self.raw.starts_with(Self::EXTERNAL_LANCE)
    }

    const EMBEDDING: &[u8] = b"\xffEMB";

    pub fn is_embedding(&self) -> bool {
        self.raw.starts_with(Self::EMBEDDING)
    }

    pub fn is_paimon_read(&self) -> bool {
        self.raw.starts_with(Self::PAIMON_READ) || self.raw.starts_with(Self::PAIMON_QUALITY) || self.raw.starts_with(Self::PAIMON_LOGICAL)
    }

    const PAIMON_LOGICAL: &[u8] = b"\xffPLR";
    const PAIMON_READ: &[u8] = b"\xffPRD";
    const PAIMON_MERGE: &[u8] = b"\xffPMM";
    const PAIMON_QUALITY: &[u8] = b"\xffPQR";
    const PAIMON_MUTATION: &[u8] = b"\xffPMW";
    const PAIMON: &[u8] = b"\xffPWR";

    pub fn is_paimon(&self) -> bool {
        self.raw.starts_with(Self::PAIMON) || self.raw.starts_with(Self::PAIMON_MUTATION) || self.raw.starts_with(Self::PAIMON_MERGE)
    }

    pub fn is_insert(&self) -> bool {
        self.raw.starts_with(Self::INSERT)
    }

    pub fn is_quality(&self) -> bool {
        self.raw.starts_with(Self::QUALITY)
    }

    pub fn is_iceberg(&self) -> bool {
        self.raw.starts_with(Self::PROJECTED) || self.raw.starts_with(Self::ICEBERG) || self.raw.starts_with(Self::INDEXED) || self.raw.starts_with(Self::NATIVE_ANN) || self.raw.starts_with(Self::NATIVE_TEXT)
    }

    pub(super) fn verify(
        &self,
        intent: &WorkerExecutionProofIntent,
        provider: &CryptoProvider,
    ) -> Option<ReadTaskApproval> {
        if self.raw.len() > Self::MAX_BYTES
            || self.canonical_root_route.is_empty()
            || self.canonical_root_route.len() > 4096
            || !intent.validate()
        {
            return None;
        }
        let mut input = self.raw.as_slice();
        let embedding = if self.is_embedding() {
            input = input.strip_prefix(Self::EMBEDDING)?;
            Some((text(&mut input)?, digest(&mut input)?))
        } else {
            None
        };
        let mut native_ann=None;
        let mut projected=None;
        let mut materialization = None;
        let mut materialization_empty = None;
        let mut materialization_full=None;
        let materialization_dependency=self.raw.starts_with(Self::MATERIALIZATION_DEPENDENCY);
        let materialization_interval=self.raw.starts_with(Self::MATERIALIZATION_INTERVAL);
        let materialization_native=self.raw.starts_with(Self::MATERIALIZATION_NATIVE)||materialization_dependency||materialization_interval;
        let mut materialization_reader = None;
        let mut insert = None;
        let mut indexed = None;
        let mut lance_quality=None;
        let mut protected_lance = None;
        let mut ordinary_scalar=None;
        let mut dataset_snapshot=None;
        let mut dataset_flight = None;
        let mut external_lance = None;
        let mut paimon = None;
        let mut paimon_read = None;
        let mut iceberg_cdc = false;
        let mut realtime_event = None;
        let mut lance_ordinary = None;
        let mut remote_shuffle = None;
        let mut shuffle_native = false;
        let mut shuffle_additional_inputs = Vec::new();
        let mut generation = None;
        let (iceberg, quality) = if self.is_generation() {
            input = input.strip_prefix(Self::GENERATION)?;
            let job = generation_text(&mut input)?;
            let rank = u16::from_be_bytes(input.split_off(..2)?.try_into().ok()?);
            if rank >= 4096 { return None; }
            generation = Some((job, rank, generation_text(&mut input)?));
            (None, None)
        } else if self.is_remote_shuffle() {
            input = input.strip_prefix(Self::REMOTE_SHUFFLE)?;
            let partition = input.split_off(..8)?.try_into().ok()?;
            // The receiving Worker compares this signed digest with the actual client mTLS leaf.
            digest(&mut input)?;
            let port = u16::from_be_bytes(input.split_off(..2)?.try_into().ok()?);
            // Signed independently of the coordinates. A recovery owner can
            // consume approved exchange inputs, never open another scan.
            let kind = input.split_off(..1)?[0];
            if kind > 3 && kind != 5 { return None; }
            let exchange = kind & 1 != 0;
            shuffle_native = kind & 2 != 0 || kind == 5;
            remote_shuffle = Some((partition, port, exchange));
            let selection = if kind == 5 {
                let (first, rest) = native_exchange_inputs(&mut input)?;
                shuffle_additional_inputs = rest;
                first
            } else {
                iceberg_selection(&mut input, false)?
            };
            (Some(Box::new(selection)), None)
        } else if self.is_lance_quality(){
            use meta_protocol::{source::lance::quality_read,task::window::QualityReadStage,managed::iceberg::QualityTaskApproval};
            input=input.strip_prefix(Self::QUALITY_LANCE)?;
            let stage=match input.split_off(..1)?[0]{1=>QualityReadStage::Counts,2=>QualityReadStage::Samples,_=>return None};
            let expression=digest(&mut input)?;
            let original=quality_read::Intent::decode(frame(&mut input)?).ok()?;
            let pin_revision=number(&mut input)?;let pin=digest(&mut input)?;let plan=digest(&mut input)?;let roster=digest(&mut input)?;
            if original.stage!=stage || original.expression_sha256!=expression
                || original.child_execution!=intent.execution || original.child_token!=intent.fencing_token || pin_revision==0 || pin==[0;32] {return None;}
            let q=QualityTaskApproval{parent:original.parent.execution_id.clone(),parent_token:original.parent.fence,
                rule_id:original.rule_id,rule_revision:original.rule_revision,stage,expression_sha256:expression,
                write_commit_fingerprint:original.write_commit_fingerprint};
            let task=quality_read::Task{intent:original,pin_revision,pin,plan,roster};
            task.canonical().ok()?;lance_quality=Some(task);
            (None,Some(q))
        } else if self.is_ordinary_scalar() {
            input=input.strip_prefix(Self::SCALAR_LANCE)?;
            ordinary_scalar=Some(meta_protocol::source::lance::scalar_read::Task::decode(frame(&mut input)?).ok()?);
            (None,None)
        } else if self.is_dataset_snapshot() {
            use meta_protocol::source::training::ordinary::scan::{Task,MARKER};
            input=input.strip_prefix(MARKER)?;
            dataset_snapshot=Some(Box::new(Task::decode(frame(&mut input)?).ok()?));
            (None,None)
        } else if self.is_dataset_flight() {
            use meta_protocol::source::lance::dataset_flight::{Selection, MARKER};
            input = input.strip_prefix(MARKER)?;
            dataset_flight = Some(Box::new(Selection::decode(frame(&mut input)?).ok()?));
            (None, None)
        } else if self.is_protected_lance() {
            input=input.strip_prefix(Self::PROTECTED_LANCE)?;
            protected_lance=Some(meta_protocol::source::lance::protected_task::Selection::decode(frame(&mut input)?).ok()?);
            (None,None)
        } else if self.is_lance_ordinary() {
            input = input.strip_prefix(Self::LANCE_ORDINARY)?;
            let plan =
                meta_protocol::source::ordinary::Allocation::decode(frame(&mut input)?).ok()?;
            if plan.fingerprint() != intent.seal_sha256 {
                return None;
            }
            lance_ordinary = Some(Box::new(plan));
            (None, None)
        } else if self.is_iceberg_cdc() {
            input = input.strip_prefix(Self::ICEBERG_CDC)?;
            let source = iceberg_selection(&mut input, true)?;
            iceberg_cdc = true;
            (Some(Box::new(source)), None)
        } else if self.is_realtime_event() {
            input = input.strip_prefix(Self::REALTIME_EVENT)?;
            realtime_event = Some(i64::try_from(number(&mut input)?).ok()?);
            (None, None)
        } else if self.is_paimon_read() {
            let original_quality = if input.starts_with(Self::PAIMON_QUALITY) {
                use meta_protocol::{source::paimon::quality_reader, task::window::QualityReadStage};
                input = input.strip_prefix(Self::PAIMON_QUALITY)?;
                let stage = match input.split_off(..1)?[0] { 1=>QualityReadStage::Counts, 2=>QualityReadStage::Samples, _=>return None };
                let expression = digest(&mut input)?;
                let data = frame(&mut input)?;
                if data.is_empty() || data.len()>2048 {return None;}
                let original=quality_reader::Intent::decode(data).ok()?;
                let revision=number(&mut input)?;
                let pin=digest(&mut input)?;
                if revision==0 || pin==[0;32] || original.stage!=stage || original.expression_sha256!=expression
                    || original.child_execution!=intent.execution || original.child_token!=intent.fencing_token {return None;}
                Some(Box::new(quality_reader::Task{intent:original,pin_revision:revision,pin_sha256:pin}))
            } else {None};
            let logical = original_quality.is_none() && input.starts_with(Self::PAIMON_LOGICAL);
            input = input.strip_prefix(if logical {Self::PAIMON_LOGICAL} else {Self::PAIMON_READ})?;
            let roster = !logical && input.starts_with(&[0u8; 32]);
            if roster {
                input = input.strip_prefix(&[0u8; 32][..])?.strip_prefix(b"R2")?;
            }
            // The elected Worker independently verifies the requested plan and every exact split.
            digest(&mut input)?;
            digest(&mut input)?;
            let binding = digest(&mut input)?;
            let mut selection = meta_protocol::source::paimon::PaimonReadTarget {
                logical_groups: None,
                quality: original_quality,
                authorization_revision: number(&mut input)?,
                catalog: text(&mut input)?,
                incarnation: text(&mut input)?,
                catalog_revision: number(&mut input)?,
                schema: text(&mut input)?,
                table: text(&mut input)?,
                uuid: input.split_off(..16)?.try_into().ok()?,
                head_revision: number(&mut input)?,
                snapshot: number(&mut input)?,
                request_sha256: digest(&mut input)?,
                members: Vec::new(),
            };
            if logical {
                let (groups,members)=meta_protocol::source::paimon::logical_reader::decode(&mut input,&binding)?;
                selection.logical_groups=Some(groups);
                selection.members=members;
            } else {
                let first = u32::from_be_bytes(input.split_off(..4)?.try_into().ok()?);
                if roster {
                    if first != u32::MAX { return None; }
                    let n = u16::from_be_bytes(input.split_off(..2)?.try_into().ok()?);
                    if !(2..=16).contains(&n) { return None; }
                    let mut framed = b"PANGROVA-PAIMON-MEMBERS-V2\0".to_vec();
                    framed.extend(u32::from(n).to_be_bytes());
                    let mut seen = std::collections::BTreeSet::new();
                    for _ in 0..n {
                        let ordinal = u32::from_be_bytes(input.split_off(..4)?.try_into().ok()?);
                        let member = digest(&mut input)?;
                        if !seen.insert(ordinal) || ordinal == u32::MAX { return None; }
                        selection.members.push((ordinal,member));
                        framed.extend(member);
                    }
                    if meta_common::digest::sha256(&framed) != binding { return None; }
                } else {
                    if first == u32::MAX { return None; }
                    selection.members.push((first,binding));
                }
            }
            paimon_read=Some(Box::new(selection));
            (None, None)
        } else if self.is_paimon() {
            let merge=input.starts_with(Self::PAIMON_MERGE);
            let mutation=merge || input.starts_with(Self::PAIMON_MUTATION);
            input = input.strip_prefix(if merge {Self::PAIMON_MERGE} else if mutation {Self::PAIMON_MUTATION} else {Self::PAIMON})?;
            paimon = Some(Box::new(if mutation { paimon_writer_mode(&mut input,if merge {2} else {1})? } else { paimon_selection(&mut input)? }));
            (None, None)
        } else if self.is_materialization_reader() {
            input = input.strip_prefix(Self::MATERIALIZATION_READER)?;
            let plan_sha256 = digest(&mut input)?;
            let split_sha256 = digest(&mut input)?;
            let snapshot = number(&mut input)?;
            let size = u16::from_be_bytes(input.split_off(..2)?.try_into().ok()?) as usize;
            if size == 0 || size > 16 * 1024 { return None; }
            let reader = meta_protocol::source::materialization::ReaderIntent::decode(input.split_off(..size)?).ok()?;
            let pin_revision = number(&mut input)?;
            if pin_revision <= reader.publication_revision
                || reader.owner.execution_id != intent.execution
                || reader.owner.owner_id != intent.owner_id
                || reader.owner.owner_incarnation != intent.owner_incarnation
                || reader.owner.fence != intent.fencing_token
            {
                return None;
            }
            materialization_reader = Some(meta_protocol::source::materialization::ReaderTaskSelection {
                intent: reader, pin_revision, plan_sha256, split_sha256, snapshot,
                native_head_sha256: digest(&mut input)?, metadata_sha256: digest(&mut input)?,
                roster_sha256: digest(&mut input)?, membership_sha256: digest(&mut input)?,
            });
            (None, None)
        } else if self.raw.starts_with(Self::MATERIALIZATION_EMPTY) {
            input=input.strip_prefix(Self::MATERIALIZATION_EMPTY)?;
            digest(&mut input)?; // exact Native plan digest, independently verified by both hosts
            let source_commitment=digest(&mut input)?;
            let authorization_revision=number(&mut input)?;
            let catalog_revision=number(&mut input)?;
            let source_uuid=input.split_off(..16)?.try_into().ok()?;
            let head_sha256=digest(&mut input)?;
            let proof_sha256=digest(&mut input)?;
            let metadata_sha256=digest(&mut input)?;
            let catalog=text(&mut input)?;
            let catalog_incarnation=text(&mut input)?;
            let schema=text(&mut input)?;
            let table=text(&mut input)?;
            if <[u8;32]>::from(Sha256::digest(format!("{catalog}.{schema}.{table}").as_bytes()))!=source_commitment {
                return None;
            }
            materialization_empty=Some(Box::new(meta_protocol::source::materialization::EmptyTaskSelection{
                authorization_revision,catalog_revision,source_uuid,head_sha256,proof_sha256,metadata_sha256,
                catalog,catalog_incarnation,schema,table,
                output:meta_protocol::source::materialization::TaskSelection {
                    table_uuid:input.split_off(..16)?.try_into().ok()?, reservation:digest(&mut input)?,
                    output:digest(&mut input)?,authorization:digest(&mut input)?,dependency:None,interval:None,
                },
            }));
            let empty=materialization_empty.as_ref()?;
            let source=meta_protocol::source::materialization::full_source_sha256(true,source_uuid,1,0,head_sha256,proof_sha256).ok()?;
            materialization_full=Some(full_window_selection(true,source,empty.output.reservation,empty.output.output,
                empty.output.authorization,intent.seal_sha256,&self.raw)?);
            (None,None)
        } else if materialization_interval {
            use meta_protocol::source::materialization as m;
            use meta_protocol::managed::iceberg::{IcebergTaskSelection,IcebergSnapshot};
            input=input.strip_prefix(Self::MATERIALIZATION_INTERVAL)?;
            digest(&mut input)?;let roster=digest(&mut input)?;let target_snapshot=number(&mut input)?;
            let authorization_revision=number(&mut input)?;let catalog_revision=number(&mut input)?;
            let preparation=digest(&mut input)?;let held_revision=number(&mut input)?;let publication_revision=number(&mut input)?;
            let retained_roster_sha256=digest(&mut input)?;let interval_sha256=digest(&mut input)?;
            let kind=interval_kind(*input.first()?)?;
            input=input.strip_prefix(&[kind as u8])?;
            // Grouped evidence is signed only for keyed/CDC. It sits directly
            // after the original kind tag so append/partition bytes never change.
            let grouped=if kind.grouped(){
                let (value,used)=meta_protocol::source::materialization::decode_grouped(input).ok()?;
                input=&input[used..];
                Some(value)
            }else{None};
            let base_generation=input.split_off(..16)?.try_into().ok()?;let before_snapshot=number(&mut input)?;
            let base=interval_endpoint(&mut input)?;let target=interval_endpoint(&mut input)?;
            let catalog=text(&mut input)?;let catalog_incarnation=text(&mut input)?;
            let table_uuid=input.split_off(..16)?.try_into().ok()?;let reservation=digest(&mut input)?;
            let output=digest(&mut input)?;let authorization=digest(&mut input)?;
            if target.snapshot!=target_snapshot||table_uuid==base.uuid||table_uuid==target.uuid{return None}
            let source=IcebergTaskSelection{authorization_revision,catalog_revision,catalog:catalog.clone(),catalog_incarnation:catalog_incarnation.clone(),
                schema:target.schema.clone(),table:target.table.clone(),table_uuid:target.uuid,
                snapshot:IcebergSnapshot{head_revision:target.head_revision,snapshot_id:target.snapshot,head_sha256:target.head_sha256},
                roster_sha256:target.membership_sha256,data_sha256:roster};
            let interval=m::IntervalTaskSelection{authorization_revision,catalog_revision,preparation,held_revision,publication_revision,
                retained_roster_sha256,interval_sha256,kind,base_generation,before_snapshot,base,target,catalog,catalog_incarnation,
                signed_approval_sha256:Sha256::digest(&self.raw).into(),
                signed_roster_sha256:Sha256::digest(m::interval_task_roster(intent.seal_sha256,&self.raw).ok()?).into(),
                writer_binding_sha256:m::interval_writer_binding(reservation,output,authorization,held_revision,publication_revision).ok()?,
                grouped};
            if !interval.valid(){return None}
            materialization=Some(m::TaskSelection{table_uuid,reservation,output,authorization,dependency:None,interval:Some(interval)});
            (Some(Box::new(source)),None)
        } else if self.is_materialization() {
            input=input.strip_prefix(if materialization_dependency{Self::MATERIALIZATION_DEPENDENCY}else if materialization_native{Self::MATERIALIZATION_NATIVE}else{Self::MATERIALIZATION})?;
            let source=iceberg_selection(&mut input,false)?;
            let table_uuid=input.split_off(..16)?.try_into().ok()?;
            let reservation=digest(&mut input)?;let output=digest(&mut input)?;let authorization=digest(&mut input)?;
            let dependency=if materialization_dependency{
                let reader_intent_sha256=digest(&mut input)?;
                let pin_revision=number(&mut input)?;
                let publication_revision=number(&mut input)?;
                let fields_sha256=digest(&mut input)?;
                let empty=source.data_sha256==meta_protocol::source::materialization::empty_dependency_roster();
                Some(meta_protocol::source::materialization::DependencyTaskSelection{
                    empty,
                    reader_intent_sha256,pin_revision,publication_revision,fields_sha256,
                    signed_approval_sha256:Sha256::digest(&self.raw).into(),
                    signed_roster_sha256:Sha256::digest(meta_protocol::source::materialization::dependency_task_roster(intent.seal_sha256,&self.raw).ok()?).into(),
                    writer_binding_sha256:meta_protocol::source::materialization::dependency_writer_binding(empty,reservation,output,authorization,pin_revision,publication_revision).ok()?,
                })
            }else{None};
            if materialization_native&&!materialization_dependency {
                let original=meta_protocol::source::materialization::full_source_sha256(false,source.table_uuid,
                    source.snapshot.head_revision,source.snapshot.snapshot_id,source.snapshot.head_sha256,source.roster_sha256).ok()?;
                materialization_full=Some(full_window_selection(false,original,reservation,output,authorization,intent.seal_sha256,&self.raw)?);
            }
            materialization=Some(meta_protocol::source::materialization::TaskSelection{table_uuid,reservation,output,authorization,dependency,interval:None});
            (Some(Box::new(source)), None)
        } else if self.is_insert() {
            input = input.strip_prefix(Self::INSERT)?;
            let target = iceberg_selection(&mut input, true)?;
            let writer = [digest(&mut input)?, digest(&mut input)?];
            let partitions = if let Some(rest) = input.strip_prefix(b"\xffIPW") {
                input = rest;
                Some(digest(&mut input)?)
            } else { None };
            insert = Some((writer, partitions));
            (Some(Box::new(target)), None)
        } else if self.is_quality() {
            input = input.strip_prefix(Self::QUALITY)?;
            let iceberg = iceberg_selection(&mut input, false)?;
            let purpose = quality_selection(&mut input, intent)?;
            (Some(Box::new(iceberg)), Some(purpose))
        } else if self.is_external_lance() {
            input = input.strip_prefix(Self::EXTERNAL_LANCE)?;
            // Worker and Coordinator independently verify this plan and exact split.
            digest(&mut input)?;
            digest(&mut input)?;
            let id = input.split_off(..16)?.try_into().ok()?;
            if id == [0; 16] {
                return None;
            }
            external_lance = Some(meta_protocol::source::external::TaskSelection {
                id,
                authorization_revision: number(&mut input)?,
                original_sha256: digest(&mut input)?,
            });
            (None, None)
        } else if self.raw.starts_with(Self::PROJECTED) {
            input=input.strip_prefix(Self::PROJECTED)?;
            let reader=iceberg_selection(&mut input,false)?;
            let spatial=match input.split_off_first()? {1=>false,2=>true,_=>return None};
            let value=i64::from_be_bytes(input.split_off(..8)?.try_into().ok()?);
            let sql=text(&mut input)?;
            let index=match input.split_off_first()? {
                0=>None,1=>Some((input.split_off(..16)?.try_into().ok()?,u32::from_be_bytes(input.split_off(..4)?.try_into().ok()?),
                    number(&mut input)?,digest(&mut input)?)),_=>return None};
            projected=Some(ReadTaskApproval::projected_selection(&reader,spatial,value,sql,index)?);
            (Some(Box::new(reader)),None)
        } else if self.raw.starts_with(Self::NATIVE_ANN) || self.raw.starts_with(Self::NATIVE_TEXT) {
            let is_text=self.raw.starts_with(Self::NATIVE_TEXT);
            input=input.strip_prefix(if is_text{Self::NATIVE_TEXT}else{Self::NATIVE_ANN})?;
            let a=meta_protocol::source::generation::ann_task::Task{
                index:input.split_off(..16)?.try_into().ok()?,
                generation:u32::from_be_bytes(input.split_off(..4)?.try_into().ok()?),
                plan:digest(&mut input)?,split:digest(&mut input)?,source:digest(&mut input)?,
                outputs:digest(&mut input)?,manifest:digest(&mut input)?,query:digest(&mut input)?,hold:digest(&mut input)?,
                rank:u16::from_be_bytes(input.split_off(..2)?.try_into().ok()?),
                text:if is_text {Some(meta_protocol::source::generation::text_task::Corpus{
                    rank:u16::from_be_bytes(input.split_off(..2)?.try_into().ok()?),object:digest(&mut input)?,column:text(&mut input)?})}else{None},
            };
            if !a.valid(){return None}
            native_ann=Some(a);
            (None,None)
        } else if self.raw.starts_with(Self::INDEXED) {
            input=input.strip_prefix(Self::INDEXED)?;
            let selection=iceberg_selection(&mut input,false)?;
            let index=input.split_off(..16)?.try_into().ok()?;
            let generation=u32::from_be_bytes(input.split_off(..4)?.try_into().ok()?);
            let epoch=number(&mut input)?;
            let artifact=digest(&mut input)?;
            let field=text(&mut input)?;
            let value=i64::from_be_bytes(input.split_off(..8)?.try_into().ok()?);
            indexed=Some(ReadTaskApproval::scalar_selection(index,generation,epoch,artifact,field,value)?);
            (Some(Box::new(selection)),None)
        } else if self.is_iceberg() {
            input = input.strip_prefix(Self::ICEBERG)?;
            (Some(Box::new(iceberg_selection(&mut input, false)?)), None)
        } else {
            (None, None)
        };
        let tenant = text(&mut input)?;
        let principal = text(&mut input)?;
        let acceptance_sha256 = input.split_off(..32)?.try_into().ok()?;
        let worker_id = text(&mut input)?;
        let coordinator_enrollment_revision =
            u64::from_be_bytes(input.split_off(..8)?.try_into().ok()?);
        let millis = i64::from_be_bytes(input.split_off(..8)?.try_into().ok()?);
        if millis <= 0 || coordinator_enrollment_revision == 0 || acceptance_sha256 == [0; 32] {
            return None;
        }
        let leaf = frame(&mut input)?;
        let signed = DigitallySignedStruct::read_bytes(input).ok()?;
        if !matches!(
            signed.scheme,
            SignatureScheme::ECDSA_NISTP256_SHA256
                | SignatureScheme::RSA_PSS_SHA256
                | SignatureScheme::ED25519
        ) {
            return None;
        }
        let prefix = self.raw.get(..self.raw.len().checked_sub(input.len())?)?;
        let mut message = if generation.is_some() {
            b"pangrova.generation-task.v1\0".to_vec()
        } else if embedding.is_some() {
            b"pangrova.embedding-task.v1\0".to_vec()
        } else if remote_shuffle.is_some() {
            b"pangrova.remote-shuffle-task.v1\0".to_vec()
        } else if lance_quality.is_some(){
            b"pangrova.lance-quality-task.v1\0".to_vec()
        } else if ordinary_scalar.is_some(){
            b"pangrova.lance-ordinary-scalar-task.v1\0".to_vec()
        } else if dataset_snapshot.is_some() {
            b"pangrova.dataset-ordinary-snapshot-task.v1\0".to_vec()
        } else if dataset_flight.is_some() {
            b"pangrova.dataset-blob-flight-task.v1\0".to_vec()
        } else if protected_lance.is_some() {
            b"pangrova.protected-lance-read-task.v1\0".to_vec()
        } else if lance_ordinary.is_some() {
            b"pangrova.lance-ordinary-task.v1\0".to_vec()
        } else if iceberg_cdc {
            b"pangrova.iceberg-cdc-task.v1\0".to_vec()
        } else if realtime_event.is_some() {
            b"pangrova.realtime-event-task.v1\0".to_vec()
        } else if paimon_read.as_ref().is_some_and(|r|r.logical_groups.is_some()) {
            b"pangrova.paimon-logical-read-task.v1\0".to_vec()
        } else if paimon_read.as_ref().is_some_and(|r|r.quality.is_some()) {
            b"pangrova.paimon-quality-task.v1\0".to_vec()
        } else if paimon_read.as_ref().is_some_and(|r| r.members.len() > 1) {
            b"pangrova.paimon-read-roster.v2\0".to_vec()
        } else if paimon_read.is_some() {
            b"pangrova.paimon-read-task.v1\0".to_vec()
        } else if paimon.as_ref().is_some_and(|t|t.mutation_oss) {
            if paimon.as_ref().is_some_and(|t|t.merge_actions.is_some()){b"pangrova.paimon-oss-ordered-merge.v1\0".to_vec()}
            else{b"pangrova.paimon-oss-current-mutation.v1\0".to_vec()}
        } else if paimon.as_ref().is_some_and(|t|t.merge_actions.is_some()) {
            b"pangrova.paimon-ordered-merge.v1\0".to_vec()
        } else if paimon.as_ref().is_some_and(|t|t.mutation_read.is_some()) {
            b"pangrova.paimon-current-mutation.v1\0".to_vec()
        } else if paimon.as_ref().is_some_and(|t|t.cohort.is_some()) {
            b"pangrova.paimon-write-cohort.v2\0".to_vec()
        } else if paimon.is_some() {
            b"pangrova.paimon-write-task.v2\0".to_vec()
        } else if materialization_reader.is_some() {
            b"pangrova.materialization-reader-task.v1\0".to_vec()
        } else if materialization_interval {
            b"pangrova.materialization-interval-task.v1\0".to_vec()
        } else if materialization.is_some() {
            b"pangrova.materialization-task.v1\0".to_vec()
        } else if insert.is_some() {
            b"pangrova.iceberg-write-task.v1\0".to_vec()
        } else if quality.is_some() {
            b"pangrova.quality-read-task.v1\0".to_vec()
        } else if external_lance.is_some() {
            b"pangrova.external-lance-read-task.v1\0".to_vec()
        } else if projected.is_some(){
            b"pangrova.iceberg-projected-source-read-task.v1\0".to_vec()
        } else if native_ann.as_ref().is_some_and(|a|a.text.is_some()) {
            b"pangrova.iceberg-native-text-read-task.v1\0".to_vec()
        } else if native_ann.is_some() {
            b"pangrova.iceberg-native-ann-read-task.v1\0".to_vec()
        } else if indexed.is_some() {
            b"pangrova.iceberg-scalar-read-task.v1\0".to_vec()
        } else if iceberg.is_some() {
            b"pangrova.iceberg-read-task.v1\0".to_vec()
        } else {
            b"pangrova.table-free-task.v1\0".to_vec()
        };
        for value in [
            self.canonical_root_route.as_slice(),
            intent.execution.as_bytes(),
            intent.task_id.as_bytes(),
            intent.owner_id.as_bytes(),
            intent.owner_incarnation.as_bytes(),
        ] {
            message.extend(u32::try_from(value.len()).ok()?.to_be_bytes());
            message.extend_from_slice(value);
        }
        message.extend(intent.fencing_token.to_be_bytes());
        message.extend(intent.original_control_epoch.to_be_bytes());
        message.extend(intent.attempt_sha256);
        message.extend(intent.request_sha256);
        message.extend(intent.seal_sha256);
        message.extend_from_slice(prefix);
        verify_tls13_signature(
            &message,
            &CertificateDer::from(leaf),
            &signed,
            &provider.signature_verification_algorithms,
        )
        .ok()?;
        Some(ReadTaskApproval {
            generation,
            native_ann,
            projected,
            indexed,
            remote_shuffle,
            shuffle_native,
            shuffle_additional_inputs,
            lance_ordinary,
            ordinary_scalar,protected_lance,lance_quality,dataset_snapshot,dataset_flight,
            realtime_event,
            iceberg_cdc,
            external_lance,
            embedding,
            iceberg,
            paimon,
            paimon_read,
            materialization,
            materialization_empty,
            materialization_native,
            materialization_full,
            materialization_reader,
            insert,
            quality,
            tenant,
            principal,
            acceptance_sha256,
            worker_id,
            coordinator_enrollment_revision,
            coordinator_certificate_sha256: Sha256::digest(leaf).into(),
            expires_at: InstantValue {
                epoch_second: millis / 1000,
                nano: (millis % 1000) as u32 * 1_000_000,
            },
        })
    }
}

fn full_window_selection(empty:bool,source:[u8;32],reservation:[u8;32],output:[u8;32],authorization:[u8;32],
    seal:[u8;32],raw:&[u8])->Option<meta_protocol::source::materialization::FullTaskWindowSelection>{
    use meta_protocol::source::materialization as m;
    Some(m::FullTaskWindowSelection{empty,source_sha256:source,
        writer_binding_sha256:m::full_writer_binding(empty,reservation,output,authorization,source).ok()?,
        signed_approval_sha256:Sha256::digest(raw).into(),signed_roster_sha256:Sha256::digest(m::full_task_roster(empty,seal,raw).ok()?).into()})
}

fn interval_kind(tag:u8)->Option<meta_protocol::source::materialization::IntervalKind>{
    use meta_protocol::source::materialization::IntervalKind;
    match tag{1=>Some(IntervalKind::AppendOnly),2=>Some(IntervalKind::PartitionReplace),
        3=>Some(IntervalKind::AffectedKey),4=>Some(IntervalKind::Cdc),_=>None}
}

fn number(input: &mut &[u8]) -> Option<u64> {
    let value = u64::from_be_bytes(input.split_off(..8)?.try_into().ok()?);
    (value > 0 && value <= i64::MAX as u64).then_some(value)
}

fn digest(input: &mut &[u8]) -> Option<[u8; 32]> {
    let hash = input.split_off(..32)?.try_into().ok()?;
    (hash != [0; 32]).then_some(hash)
}

fn quality_selection(
    input: &mut &[u8],
    intent: &WorkerExecutionProofIntent,
) -> Option<meta_protocol::managed::iceberg::QualityTaskApproval> {
    use meta_protocol::{managed::iceberg::QualityTaskApproval, task::window::QualityReadStage};
    let parent = text(input)?;
    let parent_token = i64::try_from(number(input)?).ok()?;
    let rule_id = number(input)?;
    let rule_revision = number(input)?;
    if parent == intent.execution || parent_token >= intent.fencing_token || rule_id > rule_revision
    {
        return None;
    }
    let purpose = *input.split_off_first()?;
    let stage = match purpose {
        1 | 3 => QualityReadStage::Counts,
        2 | 4 => QualityReadStage::Samples,
        _ => return None,
    };
    Some(QualityTaskApproval {
        parent,
        parent_token,
        rule_id,
        rule_revision,
        stage,
        expression_sha256: digest(input)?,
        write_commit_fingerprint: if purpose > 2 {
            Some(digest(input)?)
        } else {
            None
        },
    })
}

fn paimon_selection(
    input: &mut &[u8],
) -> Option<meta_protocol::source::paimon::PaimonAppendTarget> {
    paimon_writer(input,false)
}

fn paimon_writer(input: &mut &[u8], mutation: bool) -> Option<meta_protocol::source::paimon::PaimonAppendTarget> {
    paimon_writer_mode(input,if mutation{1}else{0})
}
fn paimon_writer_mode(input:&mut &[u8], mode:u8)->Option<meta_protocol::source::paimon::PaimonAppendTarget>{
    let mutation=mode!=0;
    let mut merge_actions=None;let mut mutation_oss=false;
    // The original Worker independently compares the signed plan, sink and complete bucket roster to its canonical task.
    digest(input)?;
    digest(input)?;
    let source_binding=if mutation {
        digest(input)?; // original ordered complete split digest
        let binding=digest(input)?;
        let encoded=input.split_off(..2)?;
        match (mode,encoded) {
            (1,[1,4])=>{}, (1,[3,4])=>mutation_oss=true,
            (2,[4,mask]) if meta_protocol::source::paimon::mutation::valid_merge(*mask)=>{merge_actions=Some(*mask);mutation_oss=true;},
            (2,[2,mask]) if meta_protocol::source::paimon::mutation::valid_merge(*mask)=>merge_actions=Some(*mask),
            _=>return None,
        }
        Some(binding)
    } else {None};
    let mut target = meta_protocol::source::paimon::PaimonAppendTarget {
        mutation_oss,merge_actions,mutation_read:None,
        parent_snapshot: u64::from_be_bytes(input.split_off(..8)?.try_into().ok()?),
        authorization_revision: number(input)?,
        catalog: text(input)?,
        incarnation: text(input)?,
        catalog_revision: number(input)?,
        schema: text(input)?,
        table: text(input)?,
        uuid: input.split_off(..16)?.try_into().ok()?,
        schema_id: u64::from_be_bytes(input.split_off(..8)?.try_into().ok()?),
        reference_revision: meta_protocol::managed::format::PaimonReferenceRevision(
            input.split_off(..16)?.try_into().ok()?,
        ),

        declaration_sha256: digest(input)?,
        schema_sha256: digest(input)?,
        output_sha256: digest(input)?,
        authorization_sha256: digest(input)?,
        cohort: if !mutation && input.first() == Some(&0xff) {
            *input = input.strip_prefix(b"\xffPWC")?;
            let [count,ordinal] = input.split_off(..2)?.try_into().ok()?;
            if !(2..=16).contains(&count) || ordinal >= count { return None; }
            Some(meta_protocol::source::paimon::PaimonWriterCohort { count,ordinal,roster:digest(input)?,participants:digest(input)?,allocation:digest(input)? })
        } else {None},
    };
    target.reference_revision.sequence().ok()??;
    if let Some(binding)=source_binding {
        if target.parent_snapshot==0 {return None;}
        let head_revision=number(input)?;
        let request_sha256=digest(input)?;
        let (groups,members)=meta_protocol::source::paimon::logical_reader::decode(input,&binding)?;
        target.mutation_read=Some(Box::new(meta_protocol::source::paimon::PaimonReadTarget {
            quality:None,logical_groups:Some(groups),authorization_revision:target.authorization_revision,
            catalog:target.catalog.clone(),incarnation:target.incarnation.clone(),catalog_revision:target.catalog_revision,
            schema:target.schema.clone(),table:target.table.clone(),uuid:target.uuid,head_revision,
            snapshot:target.parent_snapshot,request_sha256,members
        }));
    }
    (target.uuid != [0; 16] && target.schema_id <= 1).then_some(target)
}

fn interval_endpoint(input:&mut &[u8])->Option<meta_protocol::source::materialization::IntervalTaskEndpoint>{
    Some(meta_protocol::source::materialization::IntervalTaskEndpoint{uuid:input.split_off(..16)?.try_into().ok()?,
        head_revision:number(input)?,snapshot:number(input)?,head_sha256:digest(input)?,
        membership_sha256:digest(input)?,schema:text(input)?,table:text(input)?})
}

fn iceberg_selection(
    input: &mut &[u8],
    insert: bool,
) -> Option<meta_protocol::managed::iceberg::IcebergTaskSelection> {
    use meta_protocol::managed::iceberg::{IcebergSnapshot, IcebergTaskSelection};
    // The Worker verifies the exact Substrait bytes before forwarding the
    // original seal. Both the plan hash and the seal are covered by the signature.
    digest(input)?;
    let data_sha256 = digest(input)?;
    iceberg_source(input, insert, data_sha256)
}

/// A multi-input exchange binds one plan and the complete UUID-ordered vector of
/// native snapshots. It has no scan split and cannot authorize a producer.
fn native_exchange_inputs(
    input: &mut &[u8],
) -> Option<(meta_protocol::managed::iceberg::IcebergTaskSelection,
             Vec<meta_protocol::managed::iceberg::IcebergTaskSelection>)> {
    digest(input)?;
    let count = usize::from(*input.split_off_first()?);
    if !(2..=16).contains(&count) { return None; }
    let first = iceberg_source(input, false, [0; 32])?;
    if first.table_uuid == [0; 16] { return None; }
    let mut last = first.table_uuid;
    let mut rest = Vec::with_capacity(count - 1);
    for _ in 1..count {
        let next = iceberg_source(input, false, [0; 32])?;
        if next.table_uuid <= last || next.authorization_revision != first.authorization_revision {
            return None;
        }
        last = next.table_uuid;
        rest.push(next);
    }
    Some((first, rest))
}

fn iceberg_source(
    input: &mut &[u8],
    insert: bool,
    data_sha256: [u8; 32],
) -> Option<meta_protocol::managed::iceberg::IcebergTaskSelection> {
    let snapshot_id = if insert && input.starts_with(&(-1i64).to_be_bytes()) {
        input.split_off(..8)?;
        0
    } else {
        number(input)?
    };
    Some(IcebergTaskSelection {
        data_sha256,
        authorization_revision: number(input)?,
        catalog_revision: number(input)?,
        table_uuid: input.split_off(..16)?.try_into().ok()?,
        snapshot: IcebergSnapshot {
            head_revision: number(input)?,
            snapshot_id,
            head_sha256: digest(input)?,
        },
        roster_sha256: digest(input)?,
        catalog: text(input)?,
        catalog_incarnation: text(input)?,
        schema: text(input)?,
        table: text(input)?,
    })
}

fn frame<'a>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
    let size = u32::from_be_bytes(input.split_off(..4)?.try_into().ok()?) as usize;
    if size == 0 {
        return None;
    }
    input.split_off(..size)
}

fn generation_text(input: &mut &[u8]) -> Option<String> {
    let size = u16::from_be_bytes(input.split_off(..2)?.try_into().ok()?) as usize;
    if !(1..=1024).contains(&size) { return None; }
    let value = std::str::from_utf8(input.split_off(..size)?).ok()?;
    (!value.trim().is_empty() && !value.chars().any(char::is_control)).then(|| value.to_owned())
}

fn text(input: &mut &[u8]) -> Option<String> {
    let value = std::str::from_utf8(frame(input)?).ok()?;
    (!value.contains('\0') && !value.trim().is_empty()).then(|| value.to_owned())
}

#[cfg(test)]
mod tests;
