final class Probe {
    private static native int verify(int value);
    public static void main(String[] args) {
        if (args.length != 1) {
            throw new IllegalArgumentException("Provide the exact JNI library path");
        }
        System.load(args[0]);
        if (verify(13) != 64) {
            throw new AssertionError("JNI, C++, Rust, vector ISA or system library mismatch");
        }
        System.out.println("JNI-CXX-RUST-BLAS-GFLAGS=64");
    }
}
