import { describe, it } from 'node:test'
import assert from 'node:assert'
import { parseHeader } from '../lib/execute.ts'
import { displayBytes } from '../lib/upload.ts'

describe('execute', () => {
  it('lit une en-tête CSV point-virgule et retire les guillemets', () => {
    assert.deepEqual(parseHeader('"REG_CODE";"DEP_CODE";"COMM"'), ['REG_CODE', 'DEP_CODE', 'COMM'])
    assert.deepEqual(parseHeader('REG_CODE;DEP_CODE'), ['REG_CODE', 'DEP_CODE'])
  })

  it('formate une taille de fichier', () => {
    assert.equal(displayBytes(0), '0 octets')
    assert.equal(displayBytes(999), '999 octets')
    assert.ok(displayBytes(1500000).endsWith('Mo'))
  })
})
