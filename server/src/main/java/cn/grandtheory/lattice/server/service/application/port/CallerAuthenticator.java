package cn.grandtheory.lattice.server.service.application.port;

public interface CallerAuthenticator {
    String authenticate(String authorizationHeader, String explicitSourceRef);
}
