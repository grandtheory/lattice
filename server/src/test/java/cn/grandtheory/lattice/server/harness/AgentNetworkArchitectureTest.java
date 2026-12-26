package cn.grandtheory.lattice.server.harness;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Test;

/** 通用网络层边界：核心 domain/application 不得依赖服务适配层、框架或 SDK。 */
class AgentNetworkArchitectureTest {

    private static final JavaClasses SERVER = new ClassFileImporter()
            .importPackages("cn.grandtheory.lattice.server");

    @Test
    void networkCoreDoesNotDependOnAdaptersFrameworksOrSdk() {
        noClasses()
                .that().resideInAnyPackage(
                        "cn.grandtheory.lattice.server.domain..",
                        "cn.grandtheory.lattice.server.application..")
                .should().dependOnClassesThat()
                .resideInAnyPackage(
                        "cn.grandtheory.lattice.server.service..",
                        "cn.grandtheory.lattice.sdk..",
                        "org.springframework..",
                        "tools.jackson..",
                        "com.fasterxml..")
                .allowEmptyShould(true)
                .check(SERVER);
    }
}
