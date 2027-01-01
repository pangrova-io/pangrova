# Code standards

## Design

Name code for the behavior or resource it owns. Use familiar domain language
and preserve established wire and SDK names. Judge clarity in context.
Follow local conventions for layout, injection and naming. Extract functions
when they clarify a decision or isolate a resource.

Checkstyle size and complexity warnings guide review. The [configuration](../../config/checkstyle/checkstyle.xml)
defines enforcement. Avoid mechanical splits and forwarding wrappers.

## Runtime

- Keep public contracts typed. Use the owning API and the narrowest accurate
  dependency scope. Manage versions in the parent build.
- Carry the caller's deadline through remote calls. Distinguish a rejected
  request from an unresolved write. Preserve the original request identity.
- Make resource and thread lifetimes explicit. Close resources on failure,
  release shared ownership safely and avoid holding locks over remote I/O.
- Propagate actionable errors and preserve their causes. Log enough context
  for diagnosis without credentials, signed URLs or unauthorized data.
- Use Java resource scopes and C++ RAII. Match Arrow types, nullability and
  ownership across boundaries. Load native code through `NativeLibraryLoader`.
- Manage JNI thread attachment and references explicitly. Check pending Java
  exceptions and translate C++ failures at the JNI boundary.
- Regenerate protocol consumers together. Keep published field numbers stable
  and reserve retired numbers. Change the schema at its source.
