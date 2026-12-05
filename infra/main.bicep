// Storage (ADLS Gen2) + Azure Databricks workspace for the lakehouse.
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
  sku: { name: 'premium' }        // premium is needed for Unity Catalog; use 'standard' if you skip it
  properties: {
    managedResourceGroupId: subscriptionResourceId('Microsoft.Resources/resourceGroups', 'rg-${prefix}-dbx-managed')
  }
}

output storageAccount string = storage.name
output rawPath string = 'abfss://raw@${storage.name}.dfs.${environment().suffixes.storage}'
output lakePath string = 'abfss://lake@${storage.name}.dfs.${environment().suffixes.storage}'
output databricksUrl string = 'https://${databricks.properties.workspaceUrl}'
