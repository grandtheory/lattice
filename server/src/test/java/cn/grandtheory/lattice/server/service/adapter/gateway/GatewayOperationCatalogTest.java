package cn.grandtheory.lattice.server.service.adapter.gateway;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import cn.grandtheory.lattice.server.service.domain.NetworkErrorCode;
import cn.grandtheory.lattice.server.service.domain.NetworkException;
import java.util.Map;
import org.junit.jupiter.api.Test;

class GatewayOperationCatalogTest {

    @Test
    void catalogErrorMapsValidErrorObjectToUnsupportedPerV43Contract() {
        NetworkException withValidationCode = GatewayOperationCatalog.catalogError(
                Map.of("code", "E_VALIDATION", "message", "bad catalog"));
        assertThat(withValidationCode.code()).isEqualTo(NetworkErrorCode.UNSUPPORTED);
        assertThat(withValidationCode.getMessage()).isEqualTo("bad catalog");
        assertThat(GatewayOperationCatalog.catalogError(
                Map.of("code", "E_UNAVAILABLE", "message", "backend down")).code())
                .isEqualTo(NetworkErrorCode.UNSUPPORTED);
        assertThat(GatewayOperationCatalog.catalogError(
                Map.of("code", "E_ARBITRARY", "message", "custom")).code())
                .isEqualTo(NetworkErrorCode.UNSUPPORTED);
    }

    @Test
    void catalogErrorDefaultsToUnsupportedForMissingMessage() {
        NetworkException missing = GatewayOperationCatalog.catalogError(Map.of());
        assertThat(missing.code()).isEqualTo(NetworkErrorCode.UNSUPPORTED);
        assertThat(missing.getMessage()).isEqualTo("operation catalog unavailable");
    }

    @Test
    void catalogErrorValidatesEnvelopeTypes() {
        assertThatThrownBy(() -> GatewayOperationCatalog.catalogError("not-an-object"))
                .isInstanceOf(NetworkException.class)
                .extracting(error -> ((NetworkException) error).code())
                .isEqualTo(NetworkErrorCode.VALIDATION);
        assertThatThrownBy(() -> GatewayOperationCatalog.catalogError(
                Map.of("code", 123)))
                .isInstanceOf(NetworkException.class)
                .extracting(error -> ((NetworkException) error).code())
                .isEqualTo(NetworkErrorCode.VALIDATION);
        assertThatThrownBy(() -> GatewayOperationCatalog.catalogError(
                Map.of("message", 123)))
                .isInstanceOf(NetworkException.class)
                .extracting(error -> ((NetworkException) error).code())
                .isEqualTo(NetworkErrorCode.VALIDATION);
    }
}
