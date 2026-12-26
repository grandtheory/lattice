package cn.grandtheory.lattice.server.service.adapter.http;

import cn.grandtheory.lattice.server.service.application.ConnectionService;
import cn.grandtheory.lattice.server.service.domain.AgentCommand;
import cn.grandtheory.lattice.server.service.domain.AgentGateway;
import cn.grandtheory.lattice.server.service.domain.AgentInstance;
import cn.grandtheory.lattice.server.service.domain.CommandResult;
import cn.grandtheory.lattice.server.service.domain.OperationDescriptor;
import java.util.Map;

final class ApiMapper {
    private ApiMapper() {
    }

    static ApiModels.AgentDescriptor descriptor(AgentInstance instance, ConnectionService connections) {
        return descriptor(instance, connections, true);
    }

    static ApiModels.AgentDescriptor descriptor(AgentInstance instance, ConnectionService connections,
                                                boolean includeInstructions) {
        return new ApiModels.AgentDescriptor(
                instance.agentId(), instance.agentType(), instance.runtimeRef(), instance.displayName(),
                instance.description(), includeInstructions ? instance.instructions() : null,
                instance.protocolVersion(), instance.catalogVersion(), instance.capabilitySummary(),
                instance.listed(), connections.health(instance.agentId()).name(),
                instance.registeredAt(), instance.updatedAt(), instance.revokedAt(), instance.metadata());
    }

    static ApiModels.OperationSummary operationSummary(OperationDescriptor operation) {
        return new ApiModels.OperationSummary(
                operation.name(), operation.version(), operation.description(), operation.sideEffect(),
                operation.requiredActions(), operation.idempotent(), operation.metadata());
    }

    static ApiModels.CommandOutcome outcome(CommandResult result) {
        return new ApiModels.CommandOutcome(result.commandId(), result.correlationId(),
                result.status().name(), result.duplicate(), result.result(), result.errorCode(),
                result.errorMessage(), result.resultRef());
    }

    static ApiModels.GatewayView gateway(AgentGateway gateway) {
        return new ApiModels.GatewayView(gateway.gatewayId(), gateway.protocolVersion(), gateway.endpoint(),
                gateway.status().name(), gateway.capabilities(), gateway.metadata(),
                gateway.registeredAt(), gateway.updatedAt(), gateway.revokedAt());
    }
}
