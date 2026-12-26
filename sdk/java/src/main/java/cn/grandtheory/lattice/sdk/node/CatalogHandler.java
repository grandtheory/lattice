package cn.grandtheory.lattice.sdk.node;

import java.util.List;

import cn.grandtheory.lattice.sdk.model.OperationDescriptor;

/** Handles {@code catalog.request} frames from the Gateway. */
@FunctionalInterface
public interface CatalogHandler {

    /** Returns operations visible to the request's sourceRef; may return an empty list. */
    List<OperationDescriptor> catalog(CatalogRequest request);

    static CatalogHandler empty() {
        return request -> List.of();
    }
}
