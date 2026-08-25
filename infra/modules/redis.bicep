@description('Redis cache name.')
param cacheName string

@description('Azure region.')
param location string

@description('Tags applied to the cache.')
param tags object

@description('Principal id granted data-plane access.')
param principalId string

@description('Name of the identity, used as the access-policy alias.')
param principalName string

resource cache 'Microsoft.Cache/redis@2024-11-01' = {
  name: cacheName
  location: location
  tags: tags
  properties: {
    sku: {
      name: 'Basic'
      family: 'C'
      capacity: 1
    }
    enableNonSslPort: false
    minimumTlsVersion: '1.2'
    redisConfiguration: {
      // Cached totals are disposable by definition: a miss costs one store read, and the fail-open
      // decorator treats an outage as a miss. Evicting the least recently used entry under memory
      // pressure is therefore correct, and persistence would mean paying to durably store a cache.
      'maxmemory-policy': 'allkeys-lru'
    }
  }
}

resource accessPolicy 'Microsoft.Cache/redis/accessPolicyAssignments@2024-11-01' = {
  parent: cache
  name: 'counters-identity'
  properties: {
    accessPolicyName: 'Data Contributor'
    objectId: principalId
    objectIdAlias: principalName
  }
}

@description('StackExchange.Redis configuration string, TLS only and non-fatal on connect failure.')
output configuration string = '${cache.properties.hostName}:6380,ssl=true,abortConnect=false'

@description('Cache hostname.')
output hostName string = cache.properties.hostName
