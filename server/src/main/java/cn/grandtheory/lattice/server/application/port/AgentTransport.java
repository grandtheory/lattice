package cn.grandtheory.lattice.server.application.port;

import cn.grandtheory.lattice.server.domain.AgentEvent;
import cn.grandtheory.lattice.server.domain.AgentEventSnapshot;
import cn.grandtheory.lattice.server.domain.CommandEnvelope;
import cn.grandtheory.lattice.server.domain.CommandOutcome;
import java.util.List;

public interface AgentTransport {

    CommandOutcome send(CommandEnvelope command);

    List<AgentEvent> events(String agentId, String streamId, long sinceSeq);

    AgentEventSnapshot snapshot(String agentId, String streamId, long sinceSeq);
}
