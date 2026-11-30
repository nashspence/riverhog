from __future__ import annotations

from typing import Annotated, cast

from fastapi import Query
from http_api_contracts import BrowseScalar, IssuedBrowseToken, mutable_browse_operation
from riverhog_protocol import ArtifactDiscoveryRequest, CollectionIdParameter, SearchSort, SortOrder

from riverhog_api.auth import CatalogReader
from riverhog_api.browse import (
    BrowsePageTokenQuery,
    BrowseQueryParameter,
    canonical_selectors,
    page_payload,
    page_position,
)
from riverhog_api.deps import ContainerDep
from riverhog_api.routing import RiverhogRouter
from riverhog_api.schemas.search import DiscoveryPageOut, SearchArtifactOut, SearchOut

router = RiverhogRouter(tags=["search"])


@router.post("/artifacts/discover", response_model=DiscoveryPageOut)
def discover_artifacts(
    request: ArtifactDiscoveryRequest,
    container: ContainerDep,
    principal: CatalogReader,
    page_token: BrowsePageTokenQuery = None,
) -> DiscoveryPageOut:
    selectors = canonical_selectors(query_identity=request.identity())
    position = page_position(
        container,
        principal=principal,
        operation="artifact-discovery",
        page_token=page_token,
        selectors=selectors,
    )

    def issue_token(next_position: tuple[BrowseScalar, ...]) -> IssuedBrowseToken:
        return container.browse_tokens.issue_receipt(
            operation="artifact-discovery",
            principal={"principal_id": principal.id, "key_id": principal.key_id},
            selectors=selectors,
            position=next_position,
        )

    payload = container.search.discover(
        request=request, position=position, principal=principal, issue_token=issue_token
    )
    return DiscoveryPageOut.model_validate(payload)


@router.get(
    "/search",
    response_model=SearchOut,
    openapi_extra=mutable_browse_operation(),
)
def search(
    container: ContainerDep,
    principal: CatalogReader,
    q: BrowseQueryParameter = None,
    page_size: int = Query(25, ge=1, le=100),
    page_token: BrowsePageTokenQuery = None,
    sort: Annotated[SearchSort, Query()] = "artifact_ref",
    order: Annotated[SortOrder, Query()] = "asc",
    collection: Annotated[CollectionIdParameter | None, Query()] = None,
) -> SearchOut:
    selectors = canonical_selectors(q=q, sort=sort, order=order, collection=collection)
    position = page_position(
        container,
        principal=principal,
        operation="search",
        page_token=page_token,
        selectors=selectors,
    )
    payload = page_payload(
        container.search.search(
            q=q,
            page_size=page_size,
            position=position,
            sort=sort,
            order=order,
            collection=collection,
            principal=principal,
        ),
        container=container,
        principal=principal,
        operation="search",
        selectors=selectors,
    )
    artifacts = cast(list[dict[str, object]], payload["artifacts"])
    return SearchOut.model_validate(
        {
            **payload,
            "artifacts": [SearchArtifactOut.model_validate(record) for record in artifacts],
        }
    )
