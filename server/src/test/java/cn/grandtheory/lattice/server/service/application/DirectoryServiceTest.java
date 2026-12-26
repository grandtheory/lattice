package cn.grandtheory.lattice.server.service.application;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import cn.grandtheory.lattice.server.service.domain.NetworkException;
import org.junit.jupiter.api.Test;

class DirectoryServiceTest {

    @Test
    void validatesAgentIdPatternAndLength() {
        assertThatCode(() -> DirectoryService.validateAgentId("agent-1.test_2@x"))
                .doesNotThrowAnyException();
        assertThatCode(() -> DirectoryService.validateAgentId("a".repeat(128)))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> DirectoryService.validateAgentId(null))
                .isInstanceOf(NetworkException.class);
        assertThatThrownBy(() -> DirectoryService.validateAgentId("bad id"))
                .isInstanceOf(NetworkException.class);
        assertThatThrownBy(() -> DirectoryService.validateAgentId("agent:1"))
                .isInstanceOf(NetworkException.class);
        assertThatThrownBy(() -> DirectoryService.validateAgentId("a".repeat(129)))
                .isInstanceOf(NetworkException.class);
    }
}
