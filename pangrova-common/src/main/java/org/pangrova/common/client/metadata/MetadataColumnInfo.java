package org.pangrova.common.client.metadata;

/**
 * Column metadata from the catalog REST API.
 *
 * @param id       source field identifier, or null when the connector does not assign one
 * @param required declared nullability, or null when the connector does not publish it
 */
public record MetadataColumnInfo(Integer id, String name, String type, Boolean required) {}
