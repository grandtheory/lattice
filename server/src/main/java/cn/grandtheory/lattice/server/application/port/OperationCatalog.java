package cn.grandtheory.lattice.server.application.port;

import cn.grandtheory.lattice.server.domain.OperationDescriptor;
import java.util.List;
import java.util.Optional;

public interface OperationCatalog {

    List<OperationDescriptor> operations();

    Optional<OperationDescriptor> find(String operation);
}
