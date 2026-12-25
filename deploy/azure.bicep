// Everything outside Fabric: the landing storage, a vault, an optional paid capacity and its operator role.
// az deployment group create -g <group> -f deploy/azure.bicep -p storageAccountName=<name> ...
targetScope = 'resourceGroup'

param location string = resourceGroup().location

@description('Globally unique, 3 to 24 lower-case letters and digits.')
@minLength(3)
@maxLength(24)
param storageAccountName string

@description('Globally unique, 3 to 24 characters. Holds the Eventstream key when Entra authentication is not possible.')
@minLength(3)
@maxLength(24)
param keyVaultName string

@description('Object id of the service principal or workspace identity that the OneLake shortcut uses.')
param shortcutPrincipalId string

@description('Object id of the person or identity that uploads files and stores the secret.')
param developerPrincipalId string

@description('Principal type for developerPrincipalId.')
@allowed(['User', 'Group', 'ServicePrincipal'])
param developerPrincipalType string = 'User'

@description('Optional object id granted read-only access to Key Vault secrets.')
param keyVaultReaderPrincipalId string = ''

@description('Principal type for keyVaultReaderPrincipalId.')
@allowed(['User', 'Group', 'ServicePrincipal'])
param keyVaultReaderPrincipalType string = 'ServicePrincipal'

@description('Leave empty to skip the paid capacity (3 to 63 lower-case letters and digits). The trial does not need it.')
@maxLength(63)
param capacityName string = ''

@description('Fabric capacity SKU when capacityName is set.')
@allowed(['F2', 'F4', 'F8', 'F16', 'F32', 'F64', 'F128', 'F256', 'F512', 'F1024', 'F2048'])
param capacitySku string = 'F2'

@description('Sign-in names of the capacity administrators.')
param capacityAdmins array = []

@description('Mail address for the budget alert. Required with a paid capacity.')
param budgetEmail string = ''

@description('Monthly limit in the currency of the subscription.')
@minValue(1)
param budgetAmount int = 20

@description('Required with a paid capacity. First day of the month (yyyy-MM-01); immutable after first deployment.')
param budgetStart string = ''

var roles = {
  blobReader: '2a2b9908-6ea1-4ae2-8e65-a410df84e7d1'
  blobContributor: 'ba92f5b4-2d11-453d-a403-e96b0029c9fe'
  vaultWriter: 'b86a8fe4-44ce-4948-aee5-eccb2c155cd7'
  vaultReader: '4633458b-17de-408a-b874-0445c86b69e6'
}

resource storage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageAccountName
  location: location
  kind: 'StorageV2'
  sku: { name: 'Standard_LRS' }
  properties: {
    isHnsEnabled: true
    allowBlobPublicAccess: false
    allowSharedKeyAccess: false // Entra only: there is no key to leak
    defaultToOAuthAuthentication: true
    minimumTlsVersion: 'TLS1_2'
    supportsHttpsTrafficOnly: true
  }

  resource blobs 'blobServices' = {
    name: 'default'

    resource landing 'containers' = {
      name: 'landing'
    }
  }
}

resource vault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: keyVaultName
  location: location
  properties: {
    tenantId: subscription().tenantId
    sku: { family: 'A', name: 'standard' }
    enableRbacAuthorization: true
    enableSoftDelete: true
    softDeleteRetentionInDays: 90
    enablePurgeProtection: true
  }
}

// Reads one container, not the account.
resource shortcutReads 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storage::blobs::landing
  name: guid(storage.id, shortcutPrincipalId, roles.blobReader)
  properties: {
    principalId: shortcutPrincipalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.blobReader)
  }
}

resource developerWrites 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storage::blobs::landing
  name: guid(storage.id, developerPrincipalId, roles.blobContributor)
  properties: {
    principalId: developerPrincipalId
    principalType: developerPrincipalType
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.blobContributor)
  }
}

resource developerSecrets 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: vault
  name: guid(vault.id, developerPrincipalId, roles.vaultWriter)
  properties: {
    principalId: developerPrincipalId
    principalType: developerPrincipalType
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.vaultWriter)
  }
}

resource readerSecrets 'Microsoft.Authorization/roleAssignments@2022-04-01' = if (!empty(keyVaultReaderPrincipalId)) {
  scope: vault
  name: guid(vault.id, keyVaultReaderPrincipalId, roles.vaultReader)
  properties: {
    principalId: keyVaultReaderPrincipalId
    principalType: keyVaultReaderPrincipalType
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.vaultReader)
  }
}

resource capacity 'Microsoft.Fabric/capacities@2023-11-01' = if (!empty(capacityName)) {
  name: empty(capacityName) ? 'unused' : capacityName
  location: location
  sku: { name: capacitySku, tier: 'Fabric' }
  properties: {
    administration: { members: capacityAdmins }
  }
}

// Exactly what pausing, resuming and scaling need.
resource operatorRole 'Microsoft.Authorization/roleDefinitions@2022-04-01' = if (!empty(capacityName)) {
  name: guid(resourceGroup().id, 'fabric-capacity-operator')
  properties: {
    roleName: 'Fabric capacity operator (${resourceGroup().name})'
    description: 'Reads, scales, pauses and resumes Fabric capacities in this resource group.'
    type: 'CustomRole'
    assignableScopes: [resourceGroup().id]
    permissions: [
      {
        actions: [
          'Microsoft.Fabric/capacities/read'
          'Microsoft.Fabric/capacities/write'
          'Microsoft.Fabric/capacities/suspend/action'
          'Microsoft.Fabric/capacities/resume/action'
        ]
        notActions: []
      }
    ]
  }
}

resource developerOperates 'Microsoft.Authorization/roleAssignments@2022-04-01' = if (!empty(capacityName)) {
  scope: capacity
  name: guid(resourceGroup().id, developerPrincipalId, 'fabric-capacity-operator')
  properties: {
    principalId: developerPrincipalId
    principalType: developerPrincipalType
    roleDefinitionId: operatorRole.id
  }
}

resource budget 'Microsoft.Consumption/budgets@2023-11-01' = if (!empty(capacityName)) {
  name: 'fabric-capacity'
  properties: {
    category: 'Cost'
    amount: budgetAmount
    timeGrain: 'Monthly'
    timePeriod: { startDate: budgetStart }
    notifications: {
      half: {
        enabled: true
        operator: 'GreaterThan'
        threshold: 50
        thresholdType: 'Actual'
        contactEmails: [budgetEmail]
      }
      forecast: {
        enabled: true
        operator: 'GreaterThan'
        threshold: 80
        thresholdType: 'Forecasted'
        contactEmails: [budgetEmail]
      }
      full: {
        enabled: true
        operator: 'GreaterThan'
        threshold: 100
        thresholdType: 'Actual'
        contactEmails: [budgetEmail]
      }
    }
  }
}

output landingUrl string = storage.properties.primaryEndpoints.dfs
output keyVaultUrl string = vault.properties.vaultUri
