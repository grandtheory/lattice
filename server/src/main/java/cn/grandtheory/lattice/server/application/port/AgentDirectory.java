package cn.grandtheory.lattice.server.application.port;

import cn.grandtheory.lattice.server.domain.AgentInstance;
import java.util.List;
import java.util.Optional;

public interface AgentDirectory {

    void register(AgentInstance instance);

    void update(AgentInstance instance);

    Optional<AgentInstance> find(String agentId);

    List<AgentInstance> list();
}
