targetScope = 'resourceGroup'

@description('Short name used to derive resource names. Lowercase letters and digits only.')
@minLength(3)
@maxLength(9) // 'st' + name + a 13-character uniqueString must fit the 24-character storage limit.
param workloadName string = 'shardcnt'

@description('Azure region for every resource.')
param location string = resourceGroup().location

@description('Deployment environment, used in resource names and tags.')
@allowed(['dev', 'test', 'prod'])
param environmentName string = 'dev'

@description('Backing store the hosts should use.')
@allowed(['Cosmos', 'Tables'])
param counterProvider string = 'Cosmos'

@description('Deploy Redis as the shared total cache. Sharding makes reads expensive; this makes hot reads cheap again.')
param deployRedis bool = true

@description('Autoscale maximum RU/s for the counters container, or 0 for a serverless Cosmos account.')
@minValue(0)
@maxValue(1000000)
param cosmosAutoscaleMaxThroughput int = 0

@description('Initial shard count for new counters. Roughly the number of concurrent writer processes.')
@minValue(1)
@maxValue(4096)
param initialShardCount int = 16

@description('Shard layout. Spread scales writes past a single partition; Colocated keeps reads cheap.')
@allowed(['Spread', 'Colocated'])
param partitionMode string = 'Spread'

@description('Container image for the API. Defaults to a placeholder so the infrastructure can be deployed before the first build.')
param apiImage string = 'mcr.microsoft.com/k8se/quickstart:latest'

var suffix = uniqueString(resourceGroup().id, workloadName, environmentName)
var namePrefix = '${workloadName}-${environmentName}'
var useCosmos = counterProvider == 'Cosmos'

var tags = {
  workload: workloadName
  environment: environmentName
  pattern: 'sharded-counters'
}

// -----------------------------------------------------------------------------
// Identity
//
// One user-assigned identity is shared by the API and the Functions host, so each data-plane
// role is granted once rather than per service (ADR-0016). Neither host is issued a key or a
// connection string.
// -----------------------------------------------------------------------------

resource identity 'Microsoft.ManagedIdentity/userAssignedIdentities@2023-01-31' = {
  name: 'id-${namePrefix}'
  location: location
  tags: tags
}

// -----------------------------------------------------------------------------
// Observability
// -----------------------------------------------------------------------------

resource logAnalytics 'Microsoft.OperationalInsights/workspaces@2023-09-01' = {
  name: 'log-${namePrefix}'
  location: location
  tags: tags
  properties: {
    sku: { name: 'PerGB2018' }
    retentionInDays: 30
  }
}

resource appInsights 'Microsoft.Insights/components@2020-02-02' = {
  name: 'appi-${namePrefix}'
  location: location
  tags: tags
  kind: 'web'
  properties: {
    Application_Type: 'web'
    WorkspaceResourceId: logAnalytics.id
  }
}

// -----------------------------------------------------------------------------
// Counter storage
//
// Cosmos and Redis live in modules so their outputs are only evaluated when the module is
// actually deployed. Referencing a conditional resource's properties inline would force every
// reader — and the compiler — to reason about whether the resource exists.
// -----------------------------------------------------------------------------

module cosmos 'modules/cosmos.bicep' = if (useCosmos) {
  name: 'cosmos'
  params: {
    // Storage account names cap at 24 characters, so the workload name is capped at 9 to keep
    // every derived name inside its own limit.
    accountName: 'cosmos-${namePrefix}-${suffix}'
    location: location
    tags: tags
    principalId: identity.properties.principalId
    autoscaleMaxThroughput: cosmosAutoscaleMaxThroughput
  }
}

module redis 'modules/redis.bicep' = if (deployRedis) {
  name: 'redis'
  params: {
    cacheName: 'redis-${namePrefix}-${suffix}'
    location: location
    tags: tags
    principalId: identity.properties.principalId
    principalName: identity.name
  }
}

// Always deployed: the Functions host needs a storage account whichever counter store is chosen.
// 2 + 9 + 13 = 24 characters, exactly the limit.
resource storage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: 'st${workloadName}${suffix}'
  location: location
  tags: tags
  sku: { name: 'Standard_LRS' }
  kind: 'StorageV2'
  properties: {
    minimumTlsVersion: 'TLS1_2'
    supportsHttpsTrafficOnly: true
    allowBlobPublicAccess: false
    allowSharedKeyAccess: false // Managed identity only.
  }
}

resource tableService 'Microsoft.Storage/storageAccounts/tableServices@2023-05-01' = {
  parent: storage
  name: 'default'
}

resource countersTable 'Microsoft.Storage/storageAccounts/tableServices/tables@2023-05-01' = if (!useCosmos) {
  parent: tableService
  name: 'shardedcounters'
}

resource dedupeTable 'Microsoft.Storage/storageAccounts/tableServices/tables@2023-05-01' = if (!useCosmos) {
  parent: tableService
  name: 'shardedcountersdedupe'
}

// Storage Table Data Contributor.
var tableDataContributorId = '0a9a7e1f-b9d0-4cc4-a60d-0319b160aaa3'

resource tableRoleAssignment 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storage
  name: guid(storage.id, identity.id, tableDataContributorId)
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', tableDataContributorId)
    principalId: identity.properties.principalId
    principalType: 'ServicePrincipal'
  }
}

// Storage Blob Data Owner, required by the Functions host for its own bookkeeping and deployment
// package, not by the counter library.
var blobDataOwnerId = 'b7e6dc6d-f1e8-4753-8033-0f276bb0955b'

resource blobRoleAssignment 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storage
  name: guid(storage.id, identity.id, blobDataOwnerId)
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', blobDataOwnerId)
    principalId: identity.properties.principalId
    principalType: 'ServicePrincipal'
  }
}

// -----------------------------------------------------------------------------
// Shared application configuration
// -----------------------------------------------------------------------------

var providerSettings = useCosmos
  ? [ { name: 'ShardedCounters__Cosmos__AccountEndpoint', value: cosmos!.outputs.endpoint } ]
  : [ { name: 'ShardedCounters__Tables__ServiceUri', value: storage.properties.primaryEndpoints.table } ]

// Reached over TLS with an Entra token, so no access key ever appears in configuration.
var redisSettings = deployRedis
  ? [ { name: 'ShardedCounters__Redis__Configuration', value: redis!.outputs.configuration } ]
  : []

var counterSettings = concat(
  [
    { name: 'ShardedCounters__Provider', value: counterProvider }
    { name: 'ShardedCounters__InitialShardCount', value: string(initialShardCount) }
    { name: 'ShardedCounters__PartitionMode', value: partitionMode }
    // Names the identity for DefaultAzureCredential, which cannot otherwise tell which
    // user-assigned identity to use when a host has more than one.
    { name: 'AZURE_CLIENT_ID', value: identity.properties.clientId }
    { name: 'APPLICATIONINSIGHTS_CONNECTION_STRING', value: appInsights.properties.ConnectionString }
  ],
  providerSettings,
  redisSettings
)

// -----------------------------------------------------------------------------
// Hosting
// -----------------------------------------------------------------------------

resource containerEnvironment 'Microsoft.App/managedEnvironments@2024-03-01' = {
  name: 'cae-${namePrefix}'
  location: location
  tags: tags
  properties: {
    appLogsConfiguration: {
      destination: 'log-analytics'
      logAnalyticsConfiguration: {
        customerId: logAnalytics.properties.customerId
        sharedKey: logAnalytics.listKeys().primarySharedKey
      }
    }
  }
}

resource api 'Microsoft.App/containerApps@2024-03-01' = {
  name: 'ca-${namePrefix}-api'
  location: location
  tags: tags
  identity: {
    type: 'UserAssigned'
    userAssignedIdentities: { '${identity.id}': {} }
  }
  properties: {
    managedEnvironmentId: containerEnvironment.id
    configuration: {
      ingress: {
        external: true
        targetPort: 8080
        transport: 'auto'
      }
    }
    template: {
      containers: [
        {
          name: 'api'
          image: apiImage
          resources: {
            cpu: json('0.5')
            memory: '1Gi'
          }
          env: counterSettings
        }
      ]
      scale: {
        // At least one replica stays warm. Instance-affinity shard selection and the write-behind
        // buffer both assume a process that lives long enough to own a shard and drain on exit.
        minReplicas: 1
        maxReplicas: 10
      }
    }
  }
}

resource functionPlan 'Microsoft.Web/serverfarms@2023-12-01' = {
  name: 'plan-${namePrefix}-func'
  location: location
  tags: tags
  sku: {
    tier: 'FlexConsumption'
    name: 'FC1'
  }
  kind: 'functionapp'
  properties: { reserved: true }
}

resource functionApp 'Microsoft.Web/sites@2023-12-01' = {
  name: 'func-${namePrefix}-${suffix}'
  location: location
  tags: tags
  kind: 'functionapp,linux'
  identity: {
    type: 'UserAssigned'
    userAssignedIdentities: { '${identity.id}': {} }
  }
  properties: {
    serverFarmId: functionPlan.id
    httpsOnly: true
    functionAppConfig: {
      deployment: {
        storage: {
          type: 'blobContainer'
          value: '${storage.properties.primaryEndpoints.blob}deploymentpackage'
          authentication: {
            type: 'UserAssignedIdentity'
            userAssignedIdentityResourceId: identity.id
          }
        }
      }
      runtime: {
        name: 'dotnet-isolated'
        version: '10.0'
      }
      scaleAndConcurrency: {
        maximumInstanceCount: 40
        instanceMemoryMB: 2048
      }
    }
    siteConfig: {
      appSettings: concat(
        counterSettings,
        [
          { name: 'FUNCTIONS_EXTENSION_VERSION', value: '~4' }
          // Identity-based, so no storage account key is stored in configuration.
          { name: 'AzureWebJobsStorage__accountName', value: storage.name }
          { name: 'AzureWebJobsStorage__credential', value: 'managedidentity' }
          { name: 'AzureWebJobsStorage__clientId', value: identity.properties.clientId }
          { name: 'Maintenance__PurgeSchedule', value: '0 */15 * * * *' }
          { name: 'Maintenance__CompactionSchedule', value: '0 0 * * * *' }
        ]
      )
    }
  }
  dependsOn: [ blobRoleAssignment ]
}

@description('Public base URL of the counter API.')
output apiUrl string = 'https://${api.properties.configuration.ingress.fqdn}'

@description('Function app hostname.')
output functionAppHostName string = functionApp.properties.defaultHostName

@description('Client id of the shared managed identity, for DefaultAzureCredential.')
output managedIdentityClientId string = identity.properties.clientId

@description('Cosmos DB endpoint, empty when the Tables provider was selected.')
output cosmosEndpoint string = useCosmos ? cosmos!.outputs.endpoint : ''

@description('Table service endpoint.')
output tableEndpoint string = storage.properties.primaryEndpoints.table

@description('Redis hostname, empty when Redis was not deployed.')
output redisHostName string = deployRedis ? redis!.outputs.hostName : ''
