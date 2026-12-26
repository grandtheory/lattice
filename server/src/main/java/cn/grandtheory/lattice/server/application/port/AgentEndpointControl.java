package cn.grandtheory.lattice.server.application.port;

import cn.grandtheory.lattice.server.domain.AgentDescriptor;
import cn.grandtheory.lattice.server.domain.AgentEvent;
import cn.grandtheory.lattice.server.domain.AgentEventSnapshot;
import cn.grandtheory.lattice.server.domain.CommandEnvelope;
import cn.grandtheory.lattice.server.domain.CommandOutcome;
import cn.grandtheory.lattice.server.domain.OperationDescriptor;
import java.util.List;
import java.util.Set;

/** 单个 Agent 实例的控制端口；v41 Fake，v42 DSH Adapter 复用同一契约。 */
public interface AgentEndpointControl {

    AgentDescriptor describe();

    List<OperationDescriptor> help(Set<String> effectiveActions);

    List<OperationDescriptor> operations();

    CommandOutcome execute(CommandEnvelope command);

    List<AgentEvent> events(String streamId, long sinceSeq);

    AgentEventSnapshot snapshot(String streamId, long sinceSeq);
}
