package cn.grandtheory.lattice.server.harness;

import cn.grandtheory.lattice.server.application.port.AgentDirectory;
import cn.grandtheory.lattice.server.domain.AgentInstance;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** v41 内存参考实现；仅用于测试/内部验证。 */
final class InMemoryAgentDirectory implements AgentDirectory {

    private final Map<String, AgentInstance> instances = new LinkedHashMap<>();

    @Override
    public void register(AgentInstance instance) {
        instances.put(instance.agentId(), instance);
    }

    @Override
    public void update(AgentInstance instance) {
        instances.put(instance.agentId(), instance);
    }

    @Override
    public Optional<AgentInstance> find(String agentId) {
        return Optional.ofNullable(instances.get(agentId));
    }

    @Override
    public List<AgentInstance> list() {
        return List.copyOf(instances.values());
    }
}
