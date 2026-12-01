# Physical artifact cache bookkeeping qualification

Run `./run.sh` with a C++20 compiler. The actual production bookkeeping is
compiled without Velox or provider SDK dependencies. A standard PMR allocator
fails each successive metadata allocation for new and warm cache registration;
publication and failure cleanup require no allocation. The probe also checks
coalesced load ownership, warm credit, retained unconfirmed local cleanup,
pinned retirement/shutdown and overflow-safe UINT64 byte capacity.

The probe qualifies the shared state and accounting component. Full Native
filesystem/cache integration and real provider behavior require their own tests.
