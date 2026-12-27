package cn.grandtheory.lattice.sdk.node;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;

import org.junit.jupiter.api.Test;

class CommandDecisionTest {

    @Test
    void factoriesExposeActionAndReply() {
        assertThat(CommandDecision.ackAndHandle().action())
                .isEqualTo(CommandDecision.Action.ACK_AND_HANDLE);
        assertThat(CommandDecision.ackAndHandle().reply()).isNull();
        assertThat(CommandDecision.ackOnly().action())
                .isEqualTo(CommandDecision.Action.ACK_ONLY);
        assertThat(CommandDecision.ackOnly().reply()).isNull();
        CommandReply reply = CommandReply.success(Map.of("ok", true));
        CommandDecision resultOnly = CommandDecision.resultOnly(reply);
        assertThat(resultOnly.action()).isEqualTo(CommandDecision.Action.RESULT_ONLY);
        assertThat(resultOnly.reply()).isSameAs(reply);
    }

    @Test
    void resultOnlyRejectsNullReply() {
        assertThatThrownBy(() -> CommandDecision.resultOnly(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void commandHandlerDefaultBeforeAckIsAckAndHandle() {
        CommandHandler handler = request -> CommandReply.success(Map.of("echo", request.args().get("x")));
        NodeCommandRequest request = new NodeCommandRequest(
                "cmd-1", null, null, null, null, null, "echo",
                Map.of("x", 1), Map.of(), null);
        CommandDecision decision = handler.beforeAck(request);
        assertThat(decision.action()).isEqualTo(CommandDecision.Action.ACK_AND_HANDLE);
        assertThat(decision.reply()).isNull();
        assertThat(handler.handle(request).result()).isEqualTo(Map.of("echo", 1));
    }
}
