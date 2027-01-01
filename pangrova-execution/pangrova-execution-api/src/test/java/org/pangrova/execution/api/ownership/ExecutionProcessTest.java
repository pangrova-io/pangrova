package org.pangrova.execution.api.ownership;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class ExecutionProcessTest {

    @Test
    void ownerLengthSeparatesOtherwiseIdenticalPairsAndPreservesUnicode() {
        var first = new ExecutionProcess("节点:🚆", ":b:c");
        var second = new ExecutionProcess("节点:🚆:b", ":c");
        assertThat(first.leaseHolderId()).isNotEqualTo(second.leaseHolderId());
        assertThat(ExecutionProcess.fromLeaseHolder(first.leaseHolderId())).contains(first);
        assertThat(ExecutionProcess.fromLeaseHolder(second.leaseHolderId())).contains(second);
        assertThat(ExecutionProcess.fromLeaseHolder("node")).isEmpty();
    }

    @Test
    void malformedProcessHolderCannotAliasARealOrLogicalHolder() {
        String stored = new ExecutionProcess("ab", "c").leaseHolderId();
        assertThatIllegalArgumentException().isThrownBy(() ->
                ExecutionProcess.fromLeaseHolder(stored.replace(":2:", ":02:")));
        assertThatIllegalArgumentException().isThrownBy(() ->
                ExecutionProcess.fromLeaseHolder(stored.substring(0, stored.length() - 1)));
        assertThatIllegalArgumentException().isThrownBy(() -> new ExecutionProcess("node", "\ud800"));
        assertThatIllegalArgumentException().isThrownBy(() -> new ExecutionProcess("a\0b", "boot"));
    }
}
