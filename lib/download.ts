import fs from 'fs-extra'
import path from 'path'
import { promisify } from 'util'
import pumpCb from 'pump'
import type { AxiosInstance } from 'axios'
import type { ProcessingContext } from '@data-fair/lib-common-types/processings.js'
import type { ProcessingConfig } from '#types/processingConfig/index.ts'

const pump = promisify(pumpCb) as (...streams: unknown[]) => Promise<void>

/** Jeu de données Sitadel sur data.gouv.fr */
const DATA_GOUV_DATASET = '5a5f4f6c88ee387da4d252a3'
/** Export CSV d'un « datafile » du catalogue DiDo du SDES */
const DIDO_CSV = 'https://data.statistiques.developpement-durable.gouv.fr/dido/api/v1/datafiles'

/** Nom du fichier source, dans le répertoire de travail du passage. */
export const sourceFilePath = (tmpDir: string, processFile: string): string =>
  path.join(tmpDir, `${processFile}.csv`)

const normalize = (str: string): string => str.normalize('NFD').replace(/[\u0300-\u036f]/g, '')

/**
 * Le jeu data.gouv expose une ressource « api » par type d'autorisation, dont
 * l'URL pointe vers la page catalogue du SDES. L'identifiant du datafile y est
 * porté par le paramètre `datafileRid`, et c'est lui qui donne accès à l'export CSV.
 */
export const findDatafileRid = (
  resources: { type?: string, format?: string, title?: string, url?: string }[],
  processFile: string
): { rid: string, title: string } => {
  const matches = resources.filter(r =>
    r.type === 'main' && r.format === 'api' && normalize(r.title ?? '').includes(processFile))

  if (matches.length === 0) throw new Error(`Aucune ressource trouvée pour « ${processFile} »`)
  if (matches.length > 1) {
    throw new Error(`${matches.length} ressources correspondent à « ${processFile} » : ${matches.map(r => r.title).join(', ')}`)
  }

  const rid = matches[0].url?.split('datafileRid=')[1]
  if (!rid) throw new Error(`Impossible de lire l'identifiant du fichier dans ${matches[0].url}`)
  return { rid, title: matches[0].title ?? processFile }
}

/**
 * Écrit dans un fichier temporaire puis déplace : évite de laisser un fichier
 * partiel exploitable si le téléchargement échoue en cours de route.
 */
const withStreamableFile = async (filePath: string, fn: (ws: fs.WriteStream) => Promise<void>): Promise<void> => {
  await fs.ensureFile(filePath + '.tmp')
  await fn(fs.createWriteStream(filePath + '.tmp'))
  // force la synchronisation avant relecture, contourne un comportement erratique en NFS
  const fd = await fs.open(filePath + '.tmp', 'r')
  await fs.fsync(fd)
  await fs.close(fd)
  await fs.move(filePath + '.tmp', filePath, { overwrite: true })
}

export default async (
  processingConfig: ProcessingConfig,
  tmpDir: string,
  axios: AxiosInstance,
  log: ProcessingContext<ProcessingConfig>['log']
): Promise<void> => {
  const processFile = processingConfig.processFile
  await log.step('Téléchargement')

  const { data } = await axios.get(`https://www.data.gouv.fr/api/1/datasets/${DATA_GOUV_DATASET}/`)
  const { rid, title } = findDatafileRid(data.resources ?? [], processFile)

  const filePath = sourceFilePath(tmpDir, processFile)
  await log.info(`Téléchargement de « ${title} » dans ${filePath}`)

  const url = `${DIDO_CSV}/${rid}/csv?withColumnName=true&withColumnDescription=false&withColumnUnit=false`
  await withStreamableFile(filePath, async (writeStream) => {
    const res = await axios({ url, method: 'GET', responseType: 'stream', maxRedirects: 2 })
    await pump(res.data, writeStream)
  })

  const { size } = await fs.stat(filePath)
  await log.info(`Fichier téléchargé : ${(size / 1e6).toLocaleString('fr-FR', { maximumFractionDigits: 1 })} Mo`)
}
