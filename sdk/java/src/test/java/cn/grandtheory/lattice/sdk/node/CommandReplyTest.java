package cn.grandtheory.lattice.sdk.node;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

class CommandReplyTest {

    @Test
    void withAfterResultReturnsImmutableCopyWithoutChangingOriginal() {
        CommandReply original = CommandReply.success(Map.of("ok", true));
        AtomicInteger calls = new AtomicInteger();
        CommandReply withAction = original.withAfterResult(calls::incrementAndGet);

        assertThat(original.afterResult()).isNull();
        assertThat(withAction.afterResult()).isNotNull();
        assertThat(withAction.result()).isEqualTo(original.result());
        assertThat(withAction.failed()).isFalse();

        withAction.afterResult().run();
        assertThat(calls.get()).isEqualTo(1);
        assertThat(original.afterResult()).isNull();
    }

    @Test
    void withAfterResultPreservesFailureFields() {
        CommandReply failure = CommandReply.failure("E_TEST", "failed", true,
                Map.of("accepted", false));
        CommandReply withAction = failure.withAfterResult(() -> { });

        assertThat(withAction.failed()).isTrue();
        assertThat(withAction.errorCode()).isEqualTo("E_TEST");
        assertThat(withAction.errorMessage()).isEqualTo("failed");
        assertThat(withAction.error()).isEqualTo(failure.error());
        assertThat(withAction.result()).isEqualTo(failure.result());
        assertThat(failure.afterResult()).isNull();
    }

    @Test
    void withAfterResultRejectsNullAction() {
        CommandReply reply = CommandReply.success();
        assertThatThrownBy(() -> reply.withAfterResult(null))
                .isInstanceOf(NullPointerException.class);
    }
}
