package cn.grandtheory.lattice.server.service.application.port;

import cn.grandtheory.lattice.server.service.domain.AuditRecord;
import java.util.List;

public interface AuditStore {
    void append(AuditRecord record);
    List<AuditRecord> list();
}
