import fs from 'fs-extra'
import type { RunFunction, ProcessingContext } from '@data-fair/lib-common-types/processings.js'
import type { ProcessingConfig } from '#types/processingConfig/index.ts'
import download, { sourceFilePath } from './download.ts'
import process, { setShouldBeStopped, isStopped } from './process.ts'
import upload, { loadSchema } from './upload.ts'

export const stop = async (): Promise<void> => { setShouldBeStopped(true) }

/** Première ligne d'un fichier, sans le charger entièrement. */
const readHeaderLine = async (filePath: string): Promise<string> => {
  const stream = fs.createReadStream(filePath, { encoding: 'utf8' })
  try {
    for await (const chunk of stream) {
      const end = (chunk as string).indexOf('\n')
      if (end !== -1) return (chunk as string).slice(0, end).trim()
    }
  } finally {
    stream.destroy()
  }
  throw new Error(`Fichier sans en-tête : ${filePath}`)
}

export const parseHeader = (line: string): string[] =>
  line.split(';').map(c => c.trim().replace(/^"|"$/g, ''))

/**
 * Compare l'en-tête téléchargée au schéma embarqué et signale les écarts.
 *
 * C'est le garde-fou qui manquait en avril 2026 : le SDES avait retiré cinq
 * colonnes, ce qui a bloqué la publication du jeu de données pendant cinq mois
 * sans qu'aucun passage ne se termine en erreur.
 */
const checkSchemaDrift = async ({ processingConfig, tmpDir, log }: ProcessingContext<ProcessingConfig>): Promise<void> => {
  await log.step('Contrôle du schéma de la source')
  const header = parseHeader(await readHeaderLine(sourceFilePath(tmpDir, processingConfig.processFile)))
  const schema = await loadSchema(processingConfig.processFile) as { key: string }[]
  // colonnes ajoutées par le traitement lui-même, absentes de la source
  const produced = new Set(['latitude', 'longitude', 'parcelle', 'parcel_confidence'])
  const expected = schema.map(c => c.key).filter(k => !produced.has(k))

  const removed = expected.filter(k => !header.includes(k))
  const added = header.filter(k => !expected.includes(k))

  if (removed.length) {
    await log.warning(`${removed.length} colonne(s) attendue(s) ont disparu de la source : ${removed.join(', ')}. Les colonnes calculées et les applications qui s'y réfèrent vont cesser de fonctionner.`)
  }
  if (added.length) {
    await log.warning(`${added.length} nouvelle(s) colonne(s) dans la source : ${added.join(', ')}. Elles seront publiées sans titre ni description tant que le schéma embarqué n'est pas mis à jour.`)
  }
  if (!removed.length && !added.length) {
    await log.info(`Schéma conforme, ${header.length} colonnes`)
  }
}

/**
 * En mise à jour non forcée, refuse de publier si l'en-tête produite ne
 * correspond plus au schéma du jeu de données existant.
 */
const checkHeader = async ({ processingConfig, tmpDir, axios, log }: ProcessingContext<ProcessingConfig>): Promise<void> => {
  await log.step('Vérification de l\'en-tête du jeu de données')
  if (processingConfig.datasetMode !== 'update') throw new Error('Contrôle d\'en-tête appelé hors mode mise à jour')
  try {
    const schemaActuel = (await axios.get(`api/v1/datasets/${processingConfig.dataset.id}/schema`, { params: { calculated: false } }))
      .data.map((elem: { key: string }) => `"${elem.key}"`).join(';')
    const head = await readHeaderLine(sourceFilePath(tmpDir, processingConfig.processFile))

    if (!head.includes(schemaActuel.slice(0, head.length - 1))) {
      await log.info('Le jeu de données ne possède pas la même en-tête que le fichier téléchargé. Activez la mise à jour forcée pour mettre à jour.')
      throw new Error('En-têtes différentes entre les fichiers')
    }
    await log.info('En-têtes identiques, mise à jour')
  } catch (err) {
    await log.info(err instanceof Error ? err.message : String(err))
    throw err
  }
}

export const run: RunFunction<ProcessingConfig> = async (context) => {
  const { processingConfig, tmpDir, axios, log, patchConfig } = context
  setShouldBeStopped(false)

  await log.step('Configuration')
  await log.info(`Fichier à traiter : ${processingConfig.processFile}`)
  await log.info(`Jeu de données des parcelles : ${processingConfig.urlParcelData.href}`)
  await log.info(`Mise à jour forcée : ${processingConfig.datasetMode === 'update' ? processingConfig.forceUpdate : 'sans objet'}`)
  await log.info(`Supprimer les fichiers téléchargés : ${processingConfig.clearFiles}`)

  await download(processingConfig, tmpDir, axios, log)
  await checkSchemaDrift(context)

  if (processingConfig.datasetMode === 'update' && !processingConfig.forceUpdate) {
    await checkHeader(context)
  }

  await process(processingConfig, tmpDir, axios, log)

  if (isStopped()) {
    // un passage interrompu ne doit jamais publier un fichier tronqué
    await log.warning('Traitement interrompu, pas de publication')
    return
  }

  await upload(processingConfig, tmpDir, axios, log, patchConfig)

  if (processingConfig.clearFiles) await fs.emptyDir(tmpDir)
}
