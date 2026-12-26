package cn.grandtheory.lattice.server.harness;

import cn.grandtheory.lattice.server.application.port.AgentEndpointControl;
import cn.grandtheory.lattice.server.application.port.AgentTransport;
import cn.grandtheory.lattice.server.domain.AgentErrorCode;
import cn.grandtheory.lattice.server.domain.AgentEvent;
import cn.grandtheory.lattice.server.domain.AgentEventSnapshot;
import cn.grandtheory.lattice.server.domain.AgentNetworkException;
import cn.grandtheory.lattice.server.domain.CommandEnvelope;
import cn.grandtheory.lattice.server.domain.CommandOutcome;
import java.util.List;
import java.util.Map;

/** v41 进程内 Fake Transport；v42 换成真实 WSS 实现。 */
final class InProcessAgentTransport implements AgentTransport {

    private final Map<String, AgentEndpointControl> endpoints;

    InProcessAgentTransport(Map<String, AgentEndpointControl> endpoints) {
        this.endpoints = Map.copyOf(endpoints);
    }

    @Override
    public CommandOutcome send(CommandEnvelope command) {
        AgentEndpointControl endpoint = endpoints.get(command.targetAgentId());
        if (endpoint == null) {
            throw new AgentNetworkException(AgentErrorCode.UNAVAILABLE, "agent endpoint unavailable");
        }
        try {
            return endpoint.execute(command);
        } catch (IllegalArgumentException exception) {
            throw new AgentNetworkException(AgentErrorCode.NOT_FOUND, "resource not available");
        }
    }

    @Override
    public List<AgentEvent> events(String agentId, String streamId, long sinceSeq) {
        AgentEndpointControl endpoint = endpoint(agentId);
        return endpoint.events(streamId, sinceSeq);
    }

    @Override
    public AgentEventSnapshot snapshot(String agentId, String streamId, long sinceSeq) {
        return endpoint(agentId).snapshot(streamId, sinceSeq);
    }

    private AgentEndpointControl endpoint(String agentId) {
        AgentEndpointControl endpoint = endpoints.get(agentId);
        if (endpoint == null) {
            throw new AgentNetworkException(AgentErrorCode.UNAVAILABLE, "agent endpoint unavailable");
        }
        return endpoint;
    }
}
