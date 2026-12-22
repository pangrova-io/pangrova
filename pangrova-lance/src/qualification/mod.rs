//! Official SDK qualification fixtures; never a second production route.

#[cfg(feature = "qualification")]
#[path = "../../sdk-tests/modern-catalog/src/catalog.rs"]
pub(crate) mod catalog;

#[cfg(feature = "qualification")]
pub(crate) mod dataset_stage;

#[cfg(feature = "qualification")]
#[path = "../../sdk-tests/modern-catalog/src/fixture_scope.rs"]
pub(crate) mod fixture_scope;

#[cfg(feature = "qualification")]
#[path = "../../schema-fence/src/corpus.rs"]
pub(crate) mod schema_identity_corpus;

#[cfg(feature = "qualification")]
#[path = "../../sdk-tests/modern-catalog/src/arrow_fence_v3_tests.rs"]
pub(crate) mod arrow_fence_v3_tests;

#[cfg(all(test, feature = "official-candidate"))]
#[path = "../../sdk-tests/modern-catalog/src/ordinary_file_skew_tests.rs"]
pub(crate) mod ordinary_file_skew_tests;

#[cfg(feature = "qualification")]
#[path = "../../sdk-tests/modern-catalog/src/transaction_compatibility.rs"]
pub(crate) mod transaction_compatibility;
