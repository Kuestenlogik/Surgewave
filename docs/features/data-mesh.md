# Data Mesh

> **Enterprise Plugin**: Data Mesh (Catalog) is available as a separate plugin. See the Surgewave.Governance repository for documentation.

The Data Mesh feature provides data catalog, domain ownership, and data product management. It is delivered as an enterprise .swpkg plugin that integrates with the Surgewave broker via the `IBrokerPlugin` interface.

## Installation

```bash
surgewave plugins install Kuestenlogik.Surgewave.Governance-x.y.z.swpkg
```

Then set `Surgewave:DataMesh:Enabled` to `true` and restart the broker.

## In Control

The page *Data Mesh* lists the products of the broker's catalog. Products are registered, published, deprecated and
removed there, and held against their contract. Without the plugin the page says so. The page *Multi-Tenancy* does the
same for tenants and their namespaces, with `Surgewave:Tenancy:Enabled`.

The REST API of both is in the [REST API Reference](../reference/rest-api-reference.md#data-mesh).
