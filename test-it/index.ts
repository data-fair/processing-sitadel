import { describe, it } from 'node:test'
import assert from 'node:assert'
import processingConfigSchema from '../processing-config-schema.json' with { type: 'json' }

describe('Sitadel processing', () => {
  it('expose un schéma de configuration', () => {
    assert.equal(processingConfigSchema.type, 'object')
    assert.equal(processingConfigSchema.layout, 'tabs')
  })

  it('ne contient plus de mots-clés vjsf 2', () => {
    const leftovers: string[] = []
    const walk = (node: unknown) => {
      if (Array.isArray(node)) return node.forEach(walk)
      if (node && typeof node === 'object') {
        for (const [k, v] of Object.entries(node)) {
          if (k.startsWith('x-') && k !== 'x-exports' && !k.startsWith('x-i18n')) leftovers.push(k)
          walk(v)
        }
      }
    }
    walk(processingConfigSchema)
    assert.deepEqual(leftovers, [])
  })

  it('expose un schéma de jeu de données par fichier source', async () => {
    for (const processFile of ['logements', 'locaux', 'amenager', 'demolir']) {
      const schema = (await import(`../lib/schemas/${processFile}.json`, { with: { type: 'json' } })).default
      assert.ok(Array.isArray(schema), `${processFile} : le schéma doit être un tableau`)
      assert.ok(schema.length > 0, `${processFile} : schéma vide`)
      const keys = schema.map((c: { key: string }) => c.key)
      assert.equal(new Set(keys).size, keys.length, `${processFile} : clés en double`)
      for (const produced of ['latitude', 'longitude', 'parcelle', 'parcel_confidence']) {
        assert.ok(keys.includes(produced), `${processFile} : colonne produite ${produced} absente du schéma`)
      }
    }
  })
})
