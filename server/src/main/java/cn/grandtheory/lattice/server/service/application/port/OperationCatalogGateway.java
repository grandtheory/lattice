package cn.grandtheory.lattice.server.service.application.port;

import cn.grandtheory.lattice.server.service.domain.OperationDescriptor;
import java.time.Duration;
import java.util.List;

public interface OperationCatalogGateway {
    List<OperationDescriptor> fetch(String agentId, Duration timeout, String sourceRef);
}
