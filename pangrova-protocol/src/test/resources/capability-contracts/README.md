# Actual Native capability inventory

`actual-native-capability-inventory.bin` is the complete production Worker
advertisement, negotiated through JNI `GET_CAPABILITIES` and enriched by
`NativeCapabilityAdvertisement` with the configured model declarations. The
packaged Native runtime initializes with the immutable artifact cache enabled. It includes
the generated-values materializer, whose availability depends on the actual
immutable-cache readiness gate. It is distinct from the cache-disabled function
exporter catalogue used by function-contract tests.

## Capture provenance

The historical captures below qualify only the indicated source, producer and
byte digests. Matching the canonical descriptor digest or recomputing a catalog
manifest identity is not evidence of another Native capture. An updated fixture
must come from the original, unmodified producer output, with the producing
source revision and capture receipt verified against the successful job.
The Native CI recorder executes the exporter itself, rejects pre-existing
output, and verifies the tracked checkout and build products at capture time.
The Worker receipt instead requires the packaged image and the successful real
handshake test. Neither receipt substitutes for the ordinary regression gates.

## Function catalogue capture (CI 729)

On 2026-12-01, [CI 729, run 46734999200](https://github.com/pangrova-io/pangrova/actions/runs/46734999200)
attempt 1 built and captured the function-exporter catalogue independently on
Linux x86_64 and aarch64. Both captures identify checkout
`0082507993fc5f3cb23cd4f8f6e1db7cde613ff2`, whose tree is identical to PR #129
head `da71b766d3eaefd25f75f5846cecece2797c3710`. Their artifact manifests and
original inventory bytes were verified against the published SHA-256 digests.
The two Linux payloads are byte-identical, and both Native test jobs and their
required gates passed.

The normalized Java and Native descriptor SHA-256 is
`48a718bb167b6fd7120a73f1f773c30cc6f3e67fd6ab25263806fa90bd231dc1`
(20 descriptors, 120963 bytes). The unchanged actual exporter payload has
9 capabilities, 92 functions, no configured models, 978 registered functions,
111 definitions and one vector companion.

| Capture | GitHub artifact ID | Archive SHA-256 |
| --- | ---: | --- |
| Linux x86_64 | 15547599273 | `ce3274a8bc81c56176667c0bd122fb0ae25513c11e0f07ec8719a6bc65dfbf9e` |
| Linux aarch64 | 15551037663 | `46df34bf8c21de475935737192df19c2aff5436b9cfbfad641fe408a80414130` |

| Artifact | Bytes | SHA-256 |
| --- | ---: | --- |
| Linux x86_64 Native library | 412526744 | `4e810765b9b36358a13b82054844bdfe7b06e9c772284464543fc2bc3fc1a307` |
| Linux x86_64 function exporter | 413240080 | `b5f9f289523b4e5977000ba874cb6b0952829a8db8cd987935664d9f949c8a05` |
| Linux aarch64 Native library | 408972216 | `8afc15196705bac002c2c9e2d7126430db804285bb975f7f0aa852dad1db2170` |
| Linux aarch64 function exporter | 409598720 | `77e97ac74d262db38c3e2c9d23ee79133e3da7a4e92d035db39b089ef3d7c286` |
| Checked-in function exporter catalogue (both Linux platforms) | 784269 | `3416592406aaeb431ba38faa17f62368570b58a5c225f32a6fc1f0f46057dc4b` |

**Packaged Worker qualification in CI 729 was pending.** That run did not
complete the production image or independently capture the Worker. CI 730
subsequently produced the complete current-source Worker publication below.

## Independent packaged Worker capture (CI 730)

On 2026-12-02, [CI 730, run 46811231531](https://github.com/pangrova-io/pangrova/actions/runs/46811231531)
attempt 1 verified the canonical Linux x86_64 production image and ran the
actual `NativeCapabilityHandshakeE2ETest` before the full regression suite.
The capture records checkout `939521f3a3ddd12fd210af63f00fc14243659446`,
whose tree `993ae4e7bcbecafd72116bf212b92033a3ed018f` is identical to PR #129
head `80af97c7cbf009d1513f7c6fdc13f4499173e044`. The handshake receipt
reports one passing test, no failures, errors or skips. It identifies the
production image, packaged Native library, classifier and runtime manifest.
It compares the complete Native inventory with the Worker publication and
independently checks both configured models.

| Capture | GitHub artifact ID | Archive SHA-256 |
| --- | ---: | --- |
| Linux x86_64 packaged Worker | 15585728754 | `ade9c016ab5b239d248c96f3f5fdb4d1f88ced03fa52e7729d43bfa800cd4b56` |
| Linux x86_64 function exporter (unchanged catalogue) | 15578743728 | `5bdd06dcf617748c1f8bd04a0338f1c3f8633ce9c80805d6b7a7cb103c6a8fb3` |

| Packaged Worker evidence | Bytes | SHA-256 |
| --- | ---: | --- |
| Production Native library | 378201232 | `b33ee70fa8958472c5053b0a71586a69362673eceadc8ab1294add17dbd4b67b` |
| Runtime manifest | 134541 | `f43dd676fbeb1e816545ef8dea6e68cd9eeddf24c59b9ad2cb737be8729f5e13` |
| Image provenance | 399 | `51de4fdbbca1ba5482462349c7300bb89d5c8e448d5795e34ef56dcc85278eb7` |
| Handshake test report | 208732 | `f514e9534d324020e478b773cd25b1217d44ae696ad537c8e567283d1e5ea0a3` |
| Capture receipt | 1613 | `12884cc9f3f957a39a0bcc4e4d5220f0dfc8bd4f62f3027bd9bc4b58dab58bc5` |
| Checked-in Worker inventory | 796919 | `61bef88407af2c3162417a8b748d0b7800aad5b1903354110255aa70db1516e0` |

The receipt binds the production image
`sha256:44f5580612fedd5f7da6062701bda5cc49309fcad10b2f2b7bfc0d679cdabef6`
and Linux x86_64 classifier bundle SHA-256
`f3a755070d7a23ccfc8d1c15e03008c80d9d727f9aa6a4aa7277189f9c8c66ec`.
The inventory independently decodes with the canonical normalized descriptor
SHA-256 `48a718bb167b6fd7120a73f1f773c30cc6f3e67fd6ab25263806fa90bd231dc1`
and includes 19 capabilities, 108 functions, both configured model
declarations, and an immutable artifact cache capacity of 268435456 bytes.
The current-source Linux function-exporter capture was independently verified
byte-identical to the existing catalogue (9 capabilities, 92 functions, no
models and cache disabled); its raw fixture remains unchanged.

The complete Worker fixture is the original, unmodified artifact payload,
including the actual model identities and provenance. CI 730's full regression
still encountered the old checked-in Worker fixture. The successful independent
handshake qualifies this capture; it is not a claim of full-regression success
or production readiness. All ordinary comparison and regression gates remain
in force against the updated fixtures.

## November 29 Lance sidecar version capture

On 2026-11-29 the macOS arm64 capture used the Lance sidecar version protocol
at `ce361ffa4`. The current protobuf descriptors, capability handlers, JNI entry
points and Lance control consumers were compiled and linked into the native
library and function exporter. The packaged Worker handshake passed with
PostgreSQL and both configured models. Each inventory reports the normalized
descriptor SHA-256 `0672722c56d4b1bd764220db7a87554a2d00c335a527152896cfb971ab495974`.

| Artifact | Bytes | SHA-256 | Capabilities / functions / models |
| --- | ---: | --- | ---: |
| Native library | 324794405 | `5a84ac44dacaf623c79b21fb410f9ecd402b5340c2b820d8035223d143ba0ad5` |  |
| Worker inventory | 796871 | `7ab0c7b1b3ddb5f14a4b497cad9ab34162b16088cc9c183943ca67eee2e178c3` | 19 / 108 / 2 |
| Function exporter catalogue | 784252 | `9f0f03f8fdd6a99d1821e52b71f32558e7dd216550d7e788bb0f51f5667a4cc3` | 9 / 92 / 0 |

The Worker fixture preserves both model declarations exactly as advertised.
Their deployment signatures include the normalized provider endpoint, which
the test obtains from a mapped container port. A new provider can therefore
produce different model and binding signatures. The function exporter has no
configured model declarations.

## Earlier November 28 cleanup receipt capture

On 2026-11-28 the packaged macOS arm64 Worker handshake and the matching Native
exporter captured the remote Shuffle cleanup receipt protocol. Java and Native
protoc agree on all 20 normalized descriptors, with SHA-256
`a1a877a558645239c0355160a63835907d4996867f0b5e6a7178ce5a5b667afb`.
The handshake verified the Worker publication against the actual Native
inventory and both configured model declarations.

| Artifact | Bytes | SHA-256 | Capabilities / functions / models |
| --- | ---: | --- | ---: |
| Native library | 323012149 | `d1e3b38391f0e774ef54a315343e4a1ef780eb79df35f1c37c1bc9e9c1fde7b1` | |
| Worker inventory | 796871 | `7586619016252a4e5a37bec54e685e06f44faf9bb4c0a740dc4368d3d419b007` | 19 / 108 / 2 |
| Function exporter catalogue | 784252 | `5bdae22b87f63a616b7db039cb8390f8c82f308074645973b010faec5cf0fec3` | 9 / 92 / 0 |

## November 27 object-read observation capture

On 2026-11-27 the matching macOS arm64 exporter and Java/Native Worker handshake
captured the protocol that carries Native object-read observations. The
handshake verified descriptor SHA-256
`7b8dabf824947701dcdea1a74dce511c583cf861d26a4aba01de6f2e1bdb1e96`
and checked the complete Worker publication against the actual Native inventory
and the two configured model declarations.

| Artifact | Bytes | SHA-256 | Capabilities / functions / models |
| --- | ---: | --- | ---: |
| Native library | 323011877 | `7a9ef28b0a323e0989693058e5a5960ecdbfdc191eff0c6d43c4b017531a7134` | |
| Worker inventory | 796871 | `0fce7842f202140f00be5e17c69098714b152c9781733180ad0f959def6a9c41` | 19 / 108 / 2 |
| Function exporter catalogue | 784252 | `3203d2b07d7a70ec70980f7e9f669144796a553c542f79f0f0c0d13aab5a097b` | 9 / 92 / 0 |

## November 24 multi-key pruning capture

On 2026-11-24 the macOS arm64 Worker handshake and function exporter captured
the protocol for multi-key Iceberg scan pruning. The Java/Native handshake
verified the normalized descriptor SHA-256
`06aa02534e8a4b953b936cb84b45385e9d33017a616762fdb0bbe77a7027fd2b` and checked
that the Worker publication retains every Native field alongside the deployed models.

| Artifact | Bytes | SHA-256 | Capabilities / functions / models |
| --- | ---: | --- | ---: |
| Native library | 322966197 | `86547e9227fbbce36586b2fa51ab99ab091f01bf53a595569a3b122b5ad2aa7e` | |
| Worker inventory | 796871 | `4ed7acd8840016f9ecdcfb3d5722937e02ef24f630bfac6b14ccb7cccb573197` | 19 / 108 / 2 |
| Function exporter catalogue | 784252 | `cf189dc5569ead5d44d3d31d2369a9cb64f6f1a7a5ac811b4b7857b47d5be3f1` | 9 / 92 / 0 |

## November 23 typed aggregate capture

On 2026-11-23 the packaged macOS arm64 Worker handshake and function exporter
captured the protocol for typed cross-stage aggregate states and Native Shuffle
payload statistics. Function availability, registered signatures, vector
companions and type projections match the prior capture. Both fixtures carry
descriptor SHA-256 `0a3ecc5a87007cd1d7cd2d0693c3355bfa7b7ce904e9ff212ece2f4cd2c58e66`.

| Artifact | Bytes | SHA-256 | Capabilities / functions / models |
| --- | ---: | --- | --- |
| Native library | 322931637 | `d9378b7ebde16375f5b379aa952353e7cf9efd6400019d4aeeed470d3cdd1caa` |  |
| Worker inventory | 796871 | `b3f643e25b50fe20697fc616831ffbd1366c7a8ebf9f6d1635bdc9866c6f0787` | 19 / 108 / 2 |
| Function exporter catalogue | 784252 | `295db4d5277df7fec91db8ba9192705c64b604a2ff29a695cf9dc00ee38338af` | 9 / 92 / 0 |

## November 23 scalar subquery capture

On 2026-11-23 the packaged macOS arm64 Worker handshake and matching function
exporter captured the typed scalar subquery relation. The function definitions,
registered signatures, vector companions and type projections match the prior capture.
Both fixtures carry descriptor SHA-256 `af6dc87f7a3364cce8618001c6a1d223b110d5a52fd0038c76039e695a3eed83`.

| Artifact | Bytes | SHA-256 | Capabilities / functions / models |
| --- | ---: | --- | --- |
| Native library | 322902117 | `2445a748f1c0f11e0b8e241669850d668d1fe551a2f73ac03d1251b72892b5f9` |  |
| Worker inventory | 796871 | `99b9e47647c2d2e22e9a090cf678034fcc028658c29a9a43ddd30a0fc53ea360` | 19 / 108 / 2 |
| Function exporter catalogue | 784252 | `9b0733d62d378bf5e1188bedc7684bfc8c04736166e0b42af31dd28bdf4b7391` | 9 / 92 / 0 |

## Earlier November 23 operator wait capture

On 2026-11-23 the packaged macOS arm64 Worker handshake and matching function
exporter captured the task-report protocol with per-operator blocked time and
selected wait causes. Both fixtures carry descriptor SHA-256
`584ccf8d14fd47a231c009051615d3d559c694cd03025cc12d1ce7ce3c0203a3`.

| Artifact | Bytes | SHA-256 | Capabilities / functions / models |
| --- | ---: | --- | --- |
| Native library | 322897797 | `746ca93308ac46d33f923ecc182fe81d437595b00c1bd637593925f5cc2ca38a` | |
| Worker inventory | 796871 | `431651966b187974912be8f4bf390c614daa28fb6e292c1bd9109186a7cf6ea9` | 19 / 108 / 2 |
| Function exporter catalogue | 784252 | `82ece65ae65d4feff6b8f5b9c3850614d78ff976796a889175d4eebe17f959fd` | 9 / 92 / 0 |

## Earlier November 23 sparse-key capture

On 2026-11-23 the packaged macOS arm64 Worker handshake and matching function
exporter captured the protocol for bounded disjoint build-key ranges used by
cross-stage Iceberg pruning. Both fixtures carry descriptor SHA-256
`37f4135b6b03274ca856e45c14238b44c476c8ebead26a3fe2d3bbebf25c571a`.

| Artifact | Bytes | SHA-256 | Capabilities / functions / models |
| --- | ---: | --- | --- |
| Native library | 322897717 | `8e85b615bfdce500145f4d6c98dd91ae228b30a5fab6e773d3a4410e5b172cbf` | |
| Worker inventory | 796871 | `8261167dc59c96fd96d9a2df3fa28d74a4b493460c0a3dd4a3baf572362089a8` | 19 / 108 / 2 |
| Function exporter catalogue | 784252 | `b7c7ef05a4f07a60b004a60741fb65ca04efe995e72ee8f597468221936170f5` | 9 / 92 / 0 |

## Earlier November 23 external Shuffle capture

On 2026-11-23 the packaged macOS arm64 handshake and function exporter captured
the protocol for reading contiguous groups of committed external Shuffle
partitions. Both fixtures carry descriptor SHA-256
`a15b8c21a150880296a1f9f942009e69fcbf1fec730fb1357d59d28cc459ab3a`.

| Artifact | Bytes | SHA-256 | Capabilities / functions / models |
| --- | ---: | --- | --- |
| Native library | 322896581 | `3c7475121ba3eb9c18a1af2dd0afd84ebf50e1211ba2491a1030e94ab2f82c67` | |
| Worker inventory | 796871 | `c5c4c7f05b54731056510e76c230cebe23888e6b1f56a880829d0edd95b5d882` | 19 / 108 / 2 |
| Function exporter catalogue | 784252 | `e660a45599823f027f1d56f6287556b75769d8cc87c664b36256259ae9f5a719` | 9 / 92 / 0 |

## November 22 build-key capture

On 2026-11-22 the packaged macOS arm64 handshake and function exporter captured
the protocol that carries the optional build-key ordinal and terminal range for
cross-stage Iceberg pruning. Both fixtures carry descriptor SHA-256
`f4678c47cbd8d809ae3ca4af404793664ad1d37875ffdde6a41e182eb752f4f9`.

| Artifact | Bytes | SHA-256 | Capabilities / functions / models |
| --- | ---: | --- | --- |
| Native library | 322896533 | `e5a39846999af429968696658114d045aaf017af0d1a4d71edc2edc326ff8820` | |
| Worker inventory | 796871 | `7ae52d8f18ea4292d261f8593b9cfa46de44888d2579e6301a8f99d348821b88` | 19 / 108 / 2 |
| Function exporter catalogue | 784252 | `243696b73fcb0187c34ba2946555fed89195d81366a7b915abe54430fb6b3561` | 9 / 92 / 0 |

## Earlier November 22 capture

On 2026-11-22 the packaged macOS arm64 handshake and function exporter captured
the protocol that carries typed file details in `DataSplit.file_detail`. Both
fixtures carry descriptor SHA-256
`9807e183c7e8e898eba126e76edf5c5340b5e1e8cd362adbb80909c36379f2f8`.

| Artifact | Bytes | SHA-256 | Capabilities / functions / models |
| --- | ---: | --- | ---: |
| Native library | 322875461 | `9bda01fe69b969102ee20daf9756522d88a3561485698351a35658ec70dc626d` | |
| Worker inventory | 796871 | `2bbef365dedbb9a90e6530532da414d114dc765c8c17f926f0a9d1c78bc98e92` | 19 / 108 / 2 |
| Function exporter catalogue | 784252 | `0a7561649d9f1989fd651ee746a3615de1710b3fb9c9627d761abd812660655d` | 9 / 92 / 0 |

## November 14 capture

On 2026-11-14 the macOS arm64 Worker handshake exported the current inventory
from the packaged JNI runtime with the immutable cache, governed FILE callbacks
and both configured models. The runtime exports 21 Worker native methods
under `org.pangrova.worker.jni.NativeRuntime`. The split descriptor includes
the published index artifact length and SHA-256. The cache-disabled catalogue came from the
`pangrova_function_export --catalogue` binary built alongside that runtime.

| Artifact | Bytes | SHA-256 |
| --- | ---: | --- |
| Native library | 322827909 | `6eab152f31b1f305763a87cd14d77baad01959fb4fef2a00a91a03859bc85e7d` |
| Worker inventory | 795600 | `9c4691f55ad19577ccd623af88b8344d0b4dd45d938157a9206afc6915831aa1` |
| Function exporter catalogue | 782981 | `66e4d0a405102d3d5e1b181b39201e5efe95a1401a8773856e4d9c3e32d8ed07` |

Both fixtures carry canonical descriptor SHA-256
`aeeee7695d8a30162edc9d4b0100a0a71651b0bd0e101c755b11d4976f52cbce`,
including the Coordinator partition publication evidence in the external exchange binding.
The Worker advertised 19 capabilities, 103 functions and two deployed models.
The exporter reported nine capabilities, 87 functions and zero models.

A later macOS arm64 handshake used the public Worker DML operation type,
its checked native operation codes, and task-local storage and statistics ownership.
Library SHA-256
`f93a50f7b7053256d2b1c5c439a9f4bee76255cf06f96cf42b7b05ee2c780256`
advertised the same 19 capabilities, 103 functions and descriptor. All Native
fields matched the fixture exactly. The complete 795,600-byte publication
from this deployment had SHA-256
`441c94151c3a27a3815bd939956879439fd6015f1706877960e7c7fdb08f102b`.
The two model records contain deployment-specific identities.

## October capture

The complete cache-enabled snapshot was recaptured on **2026-10-25** through
`NativeCapabilityHandshakeE2ETest`, after the worker-incarnation protocol change.
The current-source Native target built successfully and the packaged library
matched the build artifact. The real PostgreSQL/Ollama/JNI handshake passed 1/1
with no skipped tests and retained all 19 capabilities, 103 functions (including
the governed FILE callbacks), and two configured models. October capture receipts:

- Native library SHA-256: `6dbd54c01694177de9347cd9482121a1d91af95cc7ef3bbcfcc4ea1310942f38`.
- Inventory: 795,600 bytes, SHA-256
  `cd658bdd93f7e0ce23ba964ef3e997c300f7dafedba9f02495cb89339118bf87`.
- Canonical descriptor SHA-256:
  `8e19c1d352460f0f950613fb744ac0228048a6656da001b945dde5568bd46244`.
- Prepared Ollama image:
  `sha256:07fd8f7607f360ed6c29d2d976daa7ebcbe200a63b81e9daecbf561866d1cb66`.

The E2E harness now wires the production controlled-maintenance executor to real
PostgreSQL policy and lease stores. Passing `null` to the mandatory executor had
prevented coordinator startup before the handshake could run. Neither the
ownership checks nor the capability validator were relaxed for this recapture.
The protocol owner suite then passed all 465 tests across 81 classes, with zero
failures, errors, or skips, including all seven actual-inventory contract cases.
This receipt qualifies handshake and publication, not SQL feature completeness
or the full production regression.

## Historical capture and function exporter

The preceding snapshot was captured on 2026-10-21 after exposing the actual Native
`to_ieee754_32` and `to_ieee754_64` registrations through the shared SQL bindings.
This historical complete inventory came from the rebuilt runtime containing the
canonical nested-vector name binding, microsecond TIME bridge and UUID
identity/unsigned-ordering repairs. Both catalogues retain all 22 physical
projections, including UUID as its distinct logical type over HUGEINT.
The cache-disabled function catalogue was captured separately from the rebuilt
`pangrova_function_export --catalogue` executable
(SHA-256 `88d049d5767d84dc11349e6a6afcf2724ca1b344c34e453dadb1d6dc8d5fa8a6`):

- Exported catalogue: 782,981 raw bytes, SHA-256
  `1c462e4c925da95480712065b6c90f8b2e69aecdbe95d7e9602e673fee225dc0`
  (9 capabilities and 87 functions).

That historical complete cache-enabled inventory came from actual E2E JNI startup with
`PANGROVA_E2E_FILE_CAPABILITY_KEY` set, which deployed the governed FILE
callbacks before Native catalogue publication:

- Native library SHA-256: `8131c2beb2797ca186cd1114d81dd2a8e79cfb2439b72efb6196b9942524144d`.
- Inventory: 795,600 raw bytes, SHA-256
  `5dc30e6ed0a7c4c18a77841ce3ecfa8a23d2e5011a138c899f6f47cb790855d1`.

The E2E capture retained all 19 capabilities and 103 functions, including both
`file_from_url` and `file_from_bytes`, and advertised the two deployed local
model revisions. Both binary files were parsed with the generated current
protocol classes to verify their capability, function and model counts. The
protocol owner run covered 448 tests against the UUID fixtures. Its three
position-dependent declaration checks failed after adding the UUID projection;
they now locate projections by declared kind and all three passed on targeted
rerun. The rolling union covers all 448 unique cases without failures or skips;
static analysis and installation also passed. The complete UUID capture passed
1/1, checking every Native field against the production Worker publication, then
asserting both configured model identities and exporting every model and
capability. Its source run also exposed UUID SQL/parser and cold Arrow
materialization failures; handshake success does not qualify those SQL paths.
Model instance signatures and binding hashes vary with the serving
instance, so these bytes are not compared as a global constant. The fixture
update preserves the full production publication.

Tests retain every actual capability and function in the positive round trip.
Negative inputs mutate the actual inventory while retaining capability identity.
No capability is removed to bypass startup validation. This capture used the E2E
harness's packaged JNI library and runtime initialization; the ordinary handshake
E2E now retains the permanent optional capture entry point below. The fixture qualifies inventory validation against
that captured library. Subsequent UUID CAST-length and Parquet-reader repairs have
separate matching-library runtime evidence; this historical binary is not a claim
that it was recaptured from every later build. It does not qualify artifact execution, model invocation, or
end-to-end SQL.

## Recapturing the complete JNI inventory

After rebuilding and packaging the matching Native library, install its Java
consumer chain and run the ordinary packaged handshake E2E. It validates the
complete raw JNI inventory and verifies that Worker publication preserves every
Native field while adding both deployed models, before optionally exporting the
unmodified publication. Raw JNI inventory alone does not contain these Worker
model declarations. The
output path must be absolute. Use the existing local model fixture prerequisites
and a FILE capability key so the deployed model and FILE descriptors are retained:

```bash
export PANGROVA_E2E_FILE_CAPABILITY_KEY="$(openssl rand -base64 32)"
capture="$(mktemp -d)"
mvn -q -pl pangrova-testing/pangrova-testing-integration-tests -Pfull-regression \
  -Dtest=NativeCapabilityHandshakeE2ETest \
  -Dpangrova.e2e.ai.image-id="${PANGROVA_E2E_AI_IMAGE_ID:?set the verified local model image digest}" \
  -Dpangrova.e2e.native-inventory-output="$capture/actual-native-capability-inventory.bin" \
  test
```

The separate cache-disabled fixture is still produced by the matching
`pangrova_function_export --catalogue`. Both outputs must initially be stored
outside the checked-in fixture paths. Verify the actual capture receipts and
record both artifact identities, byte hashes and counts before replacing any
fixture with its original bytes. Run the affected protocol contracts against the
proposed update; an export is not a test result.


## Iceberg publication-scoped split capture

The macOS arm64 packaged handshake captured the descriptor set containing
`DataSplit.iceberg_exact_table_root` (field 14). Its SHA-256 is
`7567766ecc5c060c75087c6c4dd1a2905111fafe1b54c4d74488338cd9aeff15`.
The built JNI library, staged resource, installed Worker JAR resource and
platform classifier all contained the same library bytes (SHA-256
`d8c6d4b9b5b69a93f76a3739caa5c9d16437365475e6ac72de8f59a9d575088b`).

| Capture | Capabilities | Functions | Models | SHA-256 |
|---|---:|---:|---:|---|
| Native function exporter | 9 | 92 | 0 | `b5adc24d44d18df0fed5eecac5e52cf05b1d74634bafbb577b59cbccd08c311c` |
| Worker publication | 19 | 108 | 2 | `3c78bf07522bde8355ee24a745545540a4509544a4a9ff68cbee8d0847119a60` |

Both inventories passed Java validation. The packaged handshake verified
the complete Native publication and both Worker model identities before export.

## Paimon publication roots and Iceberg readable metrics

The macOS arm64 Worker handshake captured `DataSplit.paimon_exact_table_root`
(field 15) and `SystemTableSplitDetail.iceberg_readable_metric_fields` (field 20).
The canonical descriptor digest was
`1b6385fe1cd29b88452184f19421eaf3a30866f50e32aaded2206599091a85bc`.
The built JNI library, staged resource, installed Worker JAR and native platform
classifier all carried library SHA-256
`de31c6fcaffa0d0599dfbca9aad8981cf2de133f52f3cbb77cfcf6cc5e02e7bd`.

| Capture | Capabilities | Functions | Models | SHA-256 |
|---|---:|---:|---:|---|
| Native function exporter | 9 | 92 | 0 | `4c62db6a5587d0537504a80cbd74d4dca485cc16c24574e480545c26ffa6c43c` |
| Worker publication | 19 | 108 | 2 | `155236d13439a8c49277091e11165772043fde4b834bf03c351344c9cfe5309a` |

Java validated both inventories. The packaged handshake compared the full Native
publication and verified both deployed model identities before exporting the Worker bytes.

## CI capture retention

The existing Native platform workflow retains `native-function-catalogue-<platform>-attempt-<attempt>`
after the current-source Native CMake build and before the Native tests. The
production-regression job retains `production-worker-capability-inventory-linux-x86_64-attempt-<attempt>`
from the real packaged Worker handshake before the complete reactor regression
can encounter a stale checked-in fixture. Both artifacts carry unmodified binary
output and a `capture.json` with the checkout revision, CI run/attempt, platform,
inventory and Native library hashes. The exporter capture also identifies the
actual executable. The Worker receipt validates exactly one successful, non-skipped
handshake against the production image ID, JNI SHA-256, classifier and runtime
manifest. It records the report summary and hash rather than raw process properties
or logs.

A capture is **not** a fixture update, permission to ignore a mismatch, or a
production-readiness claim. Recover the exact run's artifacts, verify their
hashes and source, review the new complete catalogue and inventory, and explicitly
update the checked-in binary fixtures and receipt. All ordinary comparison and
full-regression gates remain in force against the checked-in files.

## Checkout-side identity rebinding (2026-12-09)

A capture carries the identity bytes of the protocol sources it was produced
against, so any `.proto` or generated-code change made every test consuming the
checked-in bytes fail with a currency error unrelated to its own claim. Several
earlier commits answered that by rewriting the identity fields inside the
tracked binaries (`3ebcd587d`, `14ca63bc0`, `7a699e352`), which broke every
byte hash recorded above and destroyed the evidentiary value of the fixture.

`org.pangrova.protocol.capability.inventory.CapturedCapabilityInventory` is now the
single rule for that rewriting, applied at read time instead of in the stored
bytes. It refreshes only the identities Native itself derives from the shared
protocol sources: `protocol.descriptor_set_sha256`,
`function_catalog.canonical_descriptor_sha256`,
`binding_declaration_sha256`, `execution_selection_sha256` and the covering
`manifest_sha256`. Capabilities, artifact formats, functions, models and the
Native engine version are never rewritten.

Consumers therefore choose deliberately:

| Accessor | Returns |
| --- | --- |
| `CanonicalCapabilityInventoryTestFixture.captured()` / `ActualNativeCatalogue.bytes()` | the tracked bytes, unmodified |
| `CanonicalCapabilityInventoryTestFixture.inventory()` / `ActualNativeCatalogue.inventory()` / `CanonicalWorkerInventory.actual()` | the capture bound to this checkout's descriptor set |

Raw-byte comparison and the recorded ledger below stay authoritative for what
Native exported. Agreement between the Native artifact and the JVM remains
asserted only by the packaged startup handshake, which is the sole place that
claim belongs; rebinding must never be applied to an inventory received from a
live Worker registration, whose identity must match the artifact that produced
it.

The tracked files were, after the identity rewrite of `7a699e352`:

| Fixture | Bytes | SHA-256 | Content |
| --- | ---: | --- | --- |
| `function-contracts/actual-native-catalogue.bin` | 784269 | `ad2c1e34b81358dba42b41e9fd8c668084e558b08283abbdd351a3de897021fa` | 9 capabilities, 978 registrations |
| `capability-contracts/actual-native-capability-inventory.bin` | 796114 | `a8ac7fed7581175bf75ebb0692c306d04bc757feb843e71b472f50981f92ca6a` | 19 capabilities, 992 registrations |

The next genuine capture replaces these bytes **unmodified**; its identity fields
are expected to differ from the current descriptor set and that is no longer a
reason to edit the file.

### Producer confirmation (2026-12-09)

The rebound bytes were checked against the actual exporter rather than against
reasoning. Rebuilding every Native product from this checkout:

```bash
./pangrova-lance/bin/build-lance-ffi.sh
cmake --build pangrova-velox/build --target pangrova_native
cmake --build pangrova-velox/build --target pangrova_function_export
./pangrova-velox/build/pangrova_function_export --catalogue > /tmp/raw.bin
```

* `cmp /tmp/raw.bin function-contracts/actual-native-catalogue.bin` reports no
  difference, so the identity fields `CapturedCapabilityInventory` derives are
  exactly the fields this Native build emits.
* `NativeCapabilityHandshakeE2ETest` passes against the packaged library, with
  `protocol.descriptor_set_sha256 = 01c40df8c3a554f6…` on both sides.
* `FunctionContractHashes.digest(manifest without manifest_sha256)` reproduces
  the exporter's own `manifest_sha256` (`879d8d65288a41ec…`), which is the same
  rule `FunctionCatalogContracts.validate` applies. The rebinding therefore
  refreshes the commitment the way Native computes it instead of inventing a
  Java-side value.

The earlier local handshake failure was a stale build, not a contract defect:
`cmake/PangrovaProtobuf.cmake` declares the `.proto` sources in `DEPENDS` and
globs them with `CONFIGURE_DEPENDS`, and `cmake/FindLanceCFFI.cmake` refuses to
configure once the Lance archive no longer matches its sources. Both sides have
to be rebuilt after a protocol change; `build-lance-ffi.sh` before configure is
required by `AGENTS.md` for that reason.

Other modules now receive this capture through the `native-capture` test jar of
`pangrova-protocol` instead of reading it from this source tree by path.

## Worker-binding capture (2026-12-09, checkout-side)

The model-binding contract changed in the same commit as this entry: `ModelBinding`
now carries the public model `signature_sha256` and an independent
`binding_contract_sha256`, and no longer transports `service_id`,
`credential_ref` or `route_policy_version`. Those are content changes inside the
`models` entries, which `CapturedCapabilityInventory` deliberately never rewrites,
so the Worker inventory needed a real capture rather than a rebinding.

This capture is checkout-side and **not** backed by a GitHub artifact. The CI
recorder refuses it by design: `record-native-capability-capture.py` requires
`linux-x86_64`, a clean tracked checkout and the CI run identity. Everything below
is therefore stated as what was actually run on this machine, not as a production
image qualification.

| Element | Value |
| --- | --- |
| Source revision | `21b17fa2f41bee8eac1f0c11de0eca4a54f7930f` plus the uncommitted model-binding contract change shipped in this commit |
| Platform | Darwin 22.6.0, arm64; clang from the pinned local LLVM toolchain |
| Native build order | `build-lance-ffi.sh`, then `cmake --build pangrova-velox/build --parallel` (clean exit) |
| `libpangrova_native.dylib` | 431782981 bytes, `9800f7a4399a9d8784c26ee9fb966ab8d045c4c18ed643eaa60650a14ea24d9e` (build output identical to the staged `pangrova-worker` test resource; both untracked) |
| AI fixture | local image `sha256:ccbba01809d99ce1a7684cbecc4d776e7eb218fc0e43b18b9630130903d2a276`, real Flyway migrations |
| Handshake | `NativeCapabilityHandshakeE2ETest` — 1 test, 0 failures, 0 errors, 0 skips, 18.82 s |
| Worker inventory (new) | 796919 bytes, `4915e429e1cd84f9c746dd6fa198b82454e61fd4ca08c634c7b75687b389c7f2` |
| Worker inventory (replaced) | 796114 bytes, `a8ac7fed7581175bf75ebb0692c306d04bc757feb843e71b472f50981f92ca6a` |
| Raw descriptor set in the capture | `bb2fa608207c378ca21f33880beaee357e9389d8d852ae2849c1532a6d7891de` (was `01c40df8c3a554f6fdb5cbb9c26a6640ff3c23e7dd3164c0791e886c4aa79ee5`) |
| Normalized canonical descriptor | `271fe1342832b5df0ea442a890ab726f2f36c68ae7f98c0d69b02bab879f7306` |
| Protocol regression | 843 tests, 0 failures, 0 errors, 0 skips |

Decoded against the canonical descriptor set, the catalogue content moved only
where the sources changed:

| Field | Replaced capture | This capture |
| --- | ---: | ---: |
| `capabilities` | 19 | 19 |
| `functions` | 106 | 108 |
| `models` | 2 | 2 |
| `function_catalog.registered_functions` | 992 | 994 |
| `function_catalog.definitions` | 111 | 111 |
| `function_catalog.physical_type_projections` | 24 | 24 |
| `function_catalog.vector_companions` | 1 | 1 |

The two added functions are `file_from_url` and `file_from_bytes` under
`extension:org.pangrova:functions_file`, which the current Native build advertises
and the December 2 capture could not.

The defect this contract change removes is visible directly in the replaced bytes:
for `local-tinyllama` the stored `binding_contract_sha256`
(`38440939112cc3ec6076bd0682f0f3b1687c1d93f00371f3e2f8f60087adf33a`) was *equal* to
that model's `signature_sha256`, i.e. the deployment fence was a copy of the public
identity and committed to nothing extra. After the change the two digests are
independent (`signature_sha256 7983be061b8418b36fb5def223373080abf0a48a0fa793d25676a6cafec7bb2f`,
`binding_contract_sha256 c2fb6dba3fb8edcf13b972106e22b52cbd6d73f267cfa7eb03f01ca961427ff8`),
and the same holds for `local-all-minilm`
(`8a8cacc58eecb95e2e2174444a69a8a5400d711fa5af138d8b79d5009681ea51` versus
`71cccbe26120a7fbd8459ab555479f6e6efd82a05672282388b90315429b141b`).

### Producer confirmation for the exporter catalogue

The same rebuild also re-ran the cache-disabled exporter so the *other* tracked
fixture could be revalidated rather than assumed:

```bash
./pangrova-velox/build/pangrova_function_export --catalogue > /tmp/raw.bin
cmp /tmp/raw.bin pangrova-protocol/src/test/resources/function-contracts/actual-native-catalogue.bin
```

Same length (784269 bytes) and, decoded, exactly three differing fields:
`protocol.descriptor_set_sha256`,
`function_catalog.canonical_descriptor_sha256` and
`function_catalog.manifest_sha256`. Those are precisely the fields
`CapturedCapabilityInventory` refreshes at read time, so
`function-contracts/actual-native-catalogue.bin`
(`ad2c1e34b81358dba42b41e9fd8c668084e558b08283abbdd351a3de897021fa`) was left
untouched, as the rebinding rule intends. The Worker inventory differed in real
content and so was replaced.

### Stable registration order capture (2026-12-22)

The exporter catalogue fixture is the unmodified 784273-byte output with
SHA-256 `d4607422e3602c2ece090d651e5daf6f09c7ad1efa6aa337fb8abf7841c797c1`.
Linux ARM [capture 17498203722](https://github.com/pangrova-io/pangrova/actions/runs/50900956651/artifacts/17498203722)
recorded source `9e7c7b01a0544e6cb28fc69947382d209de3710b`; macOS ARM
[capture 17515494573](https://github.com/pangrova-io/pangrova/actions/runs/50959160939/artifacts/17515494573)
recorded source `9ae34e272e1a38646068031ed39460828c29513f`.
These are separate CI runs. Their merge candidates share the same first parent,
with identical Native, protocol, dependency and build configuration trees.
The independent exports are byte-identical. This confirms the fixture update;
it does not replace the current CI run's platform validation.

### Generated values v3 and ExtensionMultiRel capture (2026-12-27)

[Run 52114624849](https://github.com/pangrova-io/pangrova/actions/runs/52114624849)
attempt 1 captured the unmodified output of `pangrova_function_export --catalogue`
on both platforms. The merge commit `7c43c74099c264512d1923173528c2599b0e073d`
has parents `21d5bdfc80b46f3a6c75f0af0f29e894badd2674` and
`261787646940aab35768e0d66219faa5f18d9933`. The merge and the second parent
have the same Git tree `e9b54ec8c502967613e5d3fcfac2550415a14cc2`.

| Platform | Original capture | Archive SHA-256 |
| --- | --- | --- |
| Linux x86_64 | [17986054179](https://github.com/pangrova-io/pangrova/actions/runs/52114624849/artifacts/17986054179) | `13d9d9d572ed1d6da851ab4308713dd2cd12421e83f11b565a48d7ce74f36ef2` |
| macOS ARM64 | [17980708680](https://github.com/pangrova-io/pangrova/actions/runs/52114624849/artifacts/17980708680) | `e0d6105441b798c1996fb6442764a0b0f7862988c3601264d848f43886361070` |

Both archive digests match their upload logs. Each capture receipt identifies
the same 784322-byte inventory with SHA-256
`5fb8a3fc769aafac2e03d20752a97c4934d15636f82f286f8741c1c05a785371`.
The payloads are byte-identical. Commit `501dcd247d5` introduced generated
values build capability `3.0.0`, segment format 3 and the `model_input`
argument. Commit `77082ea3588` added `ExtensionMultiRel` to the advertised
relations. Both changes are present in these exports.

The capture and retention steps succeeded. Both jobs then failed comparison
against the previous fixture at byte 1900. This update takes the Linux
payload unchanged and keeps the full byte comparison. Native regression
and packaged Worker qualification remain separate checks.
