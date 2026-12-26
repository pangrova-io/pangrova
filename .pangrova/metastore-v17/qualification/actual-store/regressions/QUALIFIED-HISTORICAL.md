# Archived one-off actual advanced ordering regression comparison

- Exact historical comparator workflow source: `2e1d703204ceb68a7b45b212b66e95191738a644`.
- Frozen pre-fix source: `a4520ad7af75deedc1684b40cb7e9ebbb7ff2503`.
- Test-only patch SHA-256: `79a123de63da78c0ace2ec9da60e3e1b3355953140dde4e0284287f1f82e0731`.
- Actual GitHub Actions run [51614862649](https://github.com/pangrova-io/pangrova/actions/runs/51614862649), job 159536072314, artifact 17781386358; artifact archive SHA-256 `639ef69899b983575dcb3ed3f7b6151fd4a6583fd8c15f1097c646f1d987cf16`.
- Independently verified distinct old/current checkout and target roots, old exact compiled executable SHA `23c6f252413ff275fecae8f068ac03eaf7d2a16812adab876f75a0088647696d`, current SHA `3aa812430d7b0ecdf6dadea26db3e843824125ba396de167f651ff828441b395`. The old exact two assertions actually failed; the current two actual tests passed. Current overall 89/90 (43 protocol, 28/29 Raft, 18 storage); explicitly adapted original 47/47, dispatcher 1272 bytes; raw unmodified official Storage Suite still fails its first sparse synthetic apply. No raw gate change.
- To reproduce the one-off comparison, check out the exact historical workflow source and run its original exact comparator script in a fresh isolated target against the exact original test-only patch. Do not run historical source on the current product workspace or treat it as a fallback. These files are historical reproducibility evidence only; the current regression test names remain mandatory in every affected actual product qualification.

Exact archived log SHA-256 identities: old RED `ed7d71bfac477632e49d699114ba328972cf54ac8f81029ebd05f516bd2fa9a2`, current tests `867f6ecc6216200b57318102623c9b0991439b2e05d1b8940cb95ba3bc4773de`, current build provenance `1c11341ddca22198598ace428124bda12648f7a9b4da1f85d2568098c74d158a`.
