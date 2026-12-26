package cn.grandtheory.lattice.server.service.application.port;

import cn.grandtheory.lattice.server.service.domain.AgentRelation;
import java.util.List;
import java.util.Optional;

public interface AgentRelationStore {
    void save(AgentRelation relation);
    void update(AgentRelation relation);
    Optional<AgentRelation> findById(String relationId);
    List<AgentRelation> list();
    List<AgentRelation> listByAgent(String agentId);
}
