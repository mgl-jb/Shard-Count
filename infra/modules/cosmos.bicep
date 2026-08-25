@description('Cosmos DB account name.')
param accountName string

@description('Azure region.')
param location string

@description('Tags applied to the account.')
param tags object

@description('Principal id of the identity granted data-plane access.')
param principalId string

@description('Autoscale maximum RU/s for the counters container, or 0 for a serverless account.')
param autoscaleMaxThroughput int = 0

var databaseName = 'shardedcounters'
var serverless = autoscaleMaxThroughput == 0

resource account 'Microsoft.DocumentDB/databaseAccounts@2024-11-15' = {
  name: accountName
  location: location
  tags: tags
  kind: 'GlobalDocumentDB'
  properties: {
    databaseAccountOfferType: 'Standard'
    // Serverless suits a counter workload's spiky, small-operation profile and avoids paying for
    // idle throughput. Pass an autoscale maximum when sustained load makes reserved RU/s cheaper.
    capabilities: serverless ? [ { name: 'EnableServerless' } ] : []
    consistencyPolicy: {
      // Session is sufficient. A total is an aggregate the cache already serves with a bounded
      // staleness window, so stronger consistency would cost RU/s to buy nothing the design uses.
      defaultConsistencyLevel: 'Session'
    }
    locations: [
      {
        locationName: location
        failoverPriority: 0
        isZoneRedundant: false
      }
    ]
    disableLocalAuth: true // Data-plane access is managed-identity only (ADR-0016).
    minimalTlsVersion: 'Tls12'
    publicNetworkAccess: 'Enabled'
  }
}

resource database 'Microsoft.DocumentDB/databaseAccounts/sqlDatabases@2024-11-15' = {
  parent: account
  name: databaseName
  properties: {
    resource: { id: databaseName }
  }
}

resource countersContainer 'Microsoft.DocumentDB/databaseAccounts/sqlDatabases/containers@2024-11-15' = {
  parent: database
  name: 'counters'
  properties: {
    resource: {
      id: 'counters'
      partitionKey: {
        paths: [ '/pk' ]
        kind: 'Hash'
      }
      // -1 enables per-item TTL without expiring anything by default, so only documents that carry
      // an explicit ttl are ever removed (ADR-0010).
      defaultTtl: -1
      indexingPolicy: {
        indexingMode: 'consistent'
        // Only the properties reads actually filter on are indexed. Indexing the whole document
        // would add RU/s to every increment — the hot path — to speed up nothing.
        includedPaths: [
          { path: '/counterId/?' }
          { path: '/family/?' }
          { path: '/epoch/?' }
          { path: '/bucket/?' }
          { path: '/docType/?' }
        ]
        excludedPaths: [ { path: '/*' } ]
      }
    }
    options: serverless ? {} : {
      autoscaleSettings: { maxThroughput: autoscaleMaxThroughput }
    }
  }
}

resource dedupeContainer 'Microsoft.DocumentDB/databaseAccounts/sqlDatabases/containers@2024-11-15' = {
  parent: database
  name: 'dedupe'
  properties: {
    resource: {
      id: 'dedupe'
      partitionKey: {
        paths: [ '/pk' ]
        kind: 'Hash'
      }
      defaultTtl: -1
      indexingPolicy: {
        indexingMode: 'consistent'
        // Deduplication records are only ever point-read by id, so no secondary index earns its
        // write cost. Expiry is handled entirely by the per-item TTL.
        includedPaths: []
        excludedPaths: [ { path: '/*' } ]
      }
    }
  }
}

// Built-in Cosmos DB Built-in Data Contributor, scoped to this account.
var dataContributorId = '00000000-0000-0000-0000-000000000002'

resource roleAssignment 'Microsoft.DocumentDB/databaseAccounts/sqlRoleAssignments@2024-11-15' = {
  parent: account
  name: guid(account.id, principalId, dataContributorId)
  properties: {
    roleDefinitionId: '${account.id}/sqlRoleDefinitions/${dataContributorId}'
    principalId: principalId
    scope: account.id
  }
}

@description('Account endpoint for DefaultAzureCredential-based clients.')
output endpoint string = account.properties.documentEndpoint

@description('Account name.')
output accountName string = account.name
