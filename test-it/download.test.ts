import { describe, it } from 'node:test'
import assert from 'node:assert'
import { findDatafileRid, sourceFilePath } from '../lib/download.ts'

const resources = [
  { type: 'main', format: 'html', title: 'Liste des permis de construire', url: 'https://x' },
  { type: 'main', format: 'api', title: "Liste des autorisations d'urbanisme créant des logements", url: 'https://x?page=datafile&datafileRid=aaa' },
  { type: 'main', format: 'api', title: "Liste des autorisations d'urbanisme créant des locaux non résidentiels", url: 'https://x?page=datafile&datafileRid=bbb' },
  { type: 'main', format: 'api', title: "Liste des permis d'aménager", url: 'https://x?page=datafile&datafileRid=ccc' },
  { type: 'main', format: 'api', title: 'Liste des permis de démolir', url: 'https://x?page=datafile&datafileRid=ddd' },
  { type: 'other', format: 'zip', title: 'Archives des données : locaux 2013 2016', url: 'https://x.zip' }
]

describe('download', () => {
  it('retrouve le datafile de chaque type, accents ignorés', () => {
    assert.equal(findDatafileRid(resources, 'logements').rid, 'aaa')
    assert.equal(findDatafileRid(resources, 'locaux').rid, 'bbb')
    assert.equal(findDatafileRid(resources, 'amenager').rid, 'ccc')
    assert.equal(findDatafileRid(resources, 'demolir').rid, 'ddd')
  })

  it('ignore les archives et la page html', () => {
    assert.equal(findDatafileRid(resources, 'locaux').title.includes('non résidentiels'), true)
  })

  it('échoue si aucune ressource ne correspond', () => {
    assert.throws(() => findDatafileRid(resources, 'inconnu'), /Aucune ressource/)
  })

  it('échoue plutôt que d\'écraser silencieusement si deux ressources correspondent', () => {
    const doubled = [...resources, { type: 'main', format: 'api', title: 'Autre fichier locaux', url: 'https://x?datafileRid=eee' }]
    assert.throws(() => findDatafileRid(doubled, 'locaux'), /2 ressources/)
  })

  it('construit un chemin de fichier déterministe', () => {
    assert.equal(sourceFilePath('/tmp/run', 'locaux'), '/tmp/run/locaux.csv')
  })
})
