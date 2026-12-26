package cn.grandtheory.lattice.server.application.port;

import cn.grandtheory.lattice.server.domain.AgentAuditRecord;
import java.util.List;

public interface AgentAuditStore {

    void append(AgentAuditRecord record);

    List<AgentAuditRecord> list();
}
