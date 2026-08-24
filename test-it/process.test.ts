import { describe, it } from 'node:test'
import assert from 'node:assert'
import { getCommCode, splitParcelQueries, confidence, measure, ensureGeocodeColumns, outputFilePath } from '../lib/process.ts'

describe('process', () => {
  it('déduit le code commune du numéro d\'enregistrement', () => {
    assert.equal(getCommCode({ NUM_DAU: '00100117V0002', COMM: '01001' }, 'locaux'), '01001')
    assert.equal(getCommCode({ NUM_PA: '01234517V0002', COMM: '12345' }, 'amenager'), '12345')
  })

  it('retombe sur COMM quand le numéro ne commence pas par zéro', () => {
    // cas de Paris, Lyon et Marseille, dont le numéro porte l'arrondissement
    assert.equal(getCommCode({ NUM_DAU: '75104117V0002', COMM: '75056' }, 'locaux'), '75056')
  })

  it('borne la longueur des requêtes parcelles', () => {
    const numbers = Array.from({ length: 600 }, (_, i) => String(i).padStart(4, '0'))
    const queries = splitParcelQueries('01001', numbers, 2000)
    assert.ok(queries.length > 1, 'la requête doit être découpée')
    for (const q of queries) {
      assert.ok(q.length <= 2100, `requête trop longue : ${q.length}`)
      assert.ok(q.startsWith('code:(/01001.{5}('), q.slice(0, 30))
    }
  })

  it('produit une seule requête pour une petite commune', () => {
    assert.equal(splitParcelQueries('01001', ['0088', '0044'], 2000).length, 1)
  })

  it('calcule un indice de confiance', () => {
    assert.equal(confidence(0, 100), '100 %')       // la deuxième est très loin
    assert.equal(confidence(50, 50), '050 %')       // ex aequo
    assert.equal(confidence(100, 1), '<25 %')       // départage peu fiable
  })

  it('mesure une distance', () => {
    assert.equal(Math.round(measure(48.8566, 2.3522, 48.8566, 2.3522)), 0)
    assert.ok(Math.abs(measure(48.85, 2.35, 48.86, 2.35) - 1112) < 20)
  })

  it('complète la réponse du géocodeur quand elle ne porte pas les résultats', () => {
    const completed = ensureGeocodeColumns('COMM,ADR_NUM_TER\n01001,12\n')
    assert.equal(completed.split('\n')[0], 'COMM,ADR_NUM_TER,result_type,latitude,longitude')
    assert.equal(completed.split('\n')[1], '01001,12,,,')
  })

  it('laisse intacte une réponse déjà complète', () => {
    const body = 'COMM,result_type,latitude,longitude\n01001,street,45.1,5.2\n'
    assert.equal(ensureGeocodeColumns(body), body)
  })

  it('construit un chemin de sortie déterministe', () => {
    assert.equal(outputFilePath('/tmp/run', 'locaux'), '/tmp/run/sitadel-locaux.csv')
  })
})
