package cn.grandtheory.lattice.server.service.application.port;

import cn.grandtheory.lattice.server.service.domain.CommandFrame;
import cn.grandtheory.lattice.server.service.domain.ResultNotice;
import cn.grandtheory.lattice.server.service.domain.RouteTarget;
import java.util.Optional;

public interface AgentTransport {
    Optional<RouteTarget> resolve(String agentId);
    void send(CommandFrame frame, RouteTarget target);
    void deliverResultToSource(String sourceAgentId, ResultNotice notice);
}
