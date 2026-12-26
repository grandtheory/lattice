package cn.grandtheory.lattice.server.harness;

import cn.grandtheory.lattice.server.application.port.AgentAuditStore;
import cn.grandtheory.lattice.server.domain.AgentAuditRecord;
import java.util.ArrayList;
import java.util.List;

final class InMemoryAgentAuditStore implements AgentAuditStore {

    private final List<AgentAuditRecord> records = new ArrayList<>();

    @Override
    public void append(AgentAuditRecord record) {
        records.add(record);
    }

    @Override
    public List<AgentAuditRecord> list() {
        return List.copyOf(records);
    }
}
