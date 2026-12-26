package cn.grandtheory.lattice.server.service;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

@AnalyzeClasses(packages = "cn.grandtheory.lattice.server.service")
public class AgentNetworkArchitectureTest {
    @ArchTest
    static final ArchRule domain_depends_only_on_jdk_and_service_domain = noClasses()
            .that().resideInAPackage("..service.domain..")
            .should().dependOnClassesThat().resideInAnyPackage(
                    "..service.adapter..", "..service.application..", "..service.config..",
                    "cn.grandtheory.lattice.server.domain..", "cn.grandtheory.lattice.server.application..",
                    "cn.grandtheory.lattice.server.adapter..",
                    "org.springframework..", "tools.jackson..", "com.fasterxml..");

    @ArchTest
    static final ArchRule application_does_not_depend_on_adapters_or_frameworks = noClasses()
            .that().resideInAPackage("..service.application..")
            .should().dependOnClassesThat().resideInAnyPackage(
                    "..service.adapter..", "..service.config..",
                    "cn.grandtheory.lattice.server.domain..", "cn.grandtheory.lattice.server.application..",
                    "cn.grandtheory.lattice.server.adapter..",
                    "org.springframework..", "tools.jackson..");

    @ArchTest
    static final ArchRule network_service_does_not_depend_on_core_or_other_systems = noClasses()
            .that().resideInAPackage("..service..")
            .should().dependOnClassesThat().resideInAnyPackage(
                    "cn.grandtheory.lattice.server.domain..",
                    "cn.grandtheory.lattice.server.application..",
                    "cn.grandtheory.lattice.server.adapter..");

    @ArchTest
    static final ArchRule no_grant_business_authorization_in_v42 = noClasses()
            .that().resideInAPackage("..service..")
            .should().dependOnClassesThat().haveSimpleNameContaining("Grant");

    @ArchTest
    static final ArchRule no_delegation_business_authorization_in_v42 = noClasses()
            .that().resideInAPackage("..service..")
            .should().dependOnClassesThat().haveSimpleNameContaining("Delegation");

    @ArchTest
    static final ArchRule no_owner_authorization_in_v42 = noClasses()
            .that().resideInAPackage("..service..")
            .should().dependOnClassesThat().haveSimpleNameContaining("Owner");
}
