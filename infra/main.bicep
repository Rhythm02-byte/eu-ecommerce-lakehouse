// Storage (ADLS Gen2), Azure Databricks workspace, and the managed identity Databricks uses to read the storage.
// No account keys: shared-key access is switched off.
// Deploy:  az deployment group create -g rg-euecom -f infra/main.bicep
param location string = resourceGroup().location
@maxLength(8)
param prefix string = 'euecom'

var storageName = toLower('${prefix}${uniqueString(resourceGroup().id)}')

resource storage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageName
  location: location
  sku: { name: 'Standard_LRS' }
  kind: 'StorageV2'
  properties: {
    isHnsEnabled: true            // hierarchical namespace = Data Lake Gen2
    minimumTlsVersion: 'TLS1_2'
    allowBlobPublicAccess: false
    allowSharedKeyAccess: false
    supportsHttpsTrafficOnly: true
  }
}

resource blob 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: storage
  name: 'default'
}

resource containers 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = [for c in ['raw', 'lake']: {
  parent: blob
  name: c
}]

resource databricks 'Microsoft.Databricks/workspaces@2024-05-01' = {
  name: 'dbw-${prefix}'
  location: location
  sku: { name: 'premium' }        // needed for Unity Catalog and serverless
  properties: {
    managedResourceGroupId: subscriptionResourceId('Microsoft.Resources/resourceGroups', 'rg-${prefix}-dbx-managed')
  }
}

// Unity Catalog reaches the storage account as this identity
resource connector 'Microsoft.Databricks/accessConnectors@2024-05-01' = {
  name: 'dbac-${prefix}'
  location: location
  identity: { type: 'SystemAssigned' }
}

var blobDataContributor = subscriptionResourceId('Microsoft.Authorization/roleDefinitions', 'ba92f5b4-2d11-453d-a403-e96b0029c9fe')

resource connectorOnStorage 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(storage.id, connector.id, blobDataContributor)
  scope: storage
  properties: {
    roleDefinitionId: blobDataContributor
    principalId: connector.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

output storageAccount string = storage.name
output accessConnectorId string = connector.id
output databricksUrl string = 'https://${databricks.properties.workspaceUrl}'
