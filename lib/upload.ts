import fs from 'fs-extra'
import path from 'path'
import { promisify } from 'util'
import FormData from 'form-data'
import type { AxiosInstance } from 'axios'
import type { ProcessingContext } from '@data-fair/lib-common-types/processings.js'
import type { ProcessingConfig } from '#types/processingConfig/index.ts'
import { outputFilePath } from './process.ts'

export const displayBytes = (aSize: number): string => {
  aSize = Math.abs(parseInt(String(aSize), 10))
  if (aSize === 0) return '0 octets'
  const def: [number, string][] = [[1, 'octets'], [1000, 'ko'], [1000 * 1000, 'Mo'], [1000 * 1000 * 1000, 'Go'], [1000 * 1000 * 1000 * 1000, 'To'], [1000 * 1000 * 1000 * 1000 * 1000, 'Po']]
  for (let i = 0; i < def.length; i++) {
    if (aSize < def[i][0]) return (aSize / def[i - 1][0]).toLocaleString('fr-FR') + ' ' + def[i - 1][1]
  }
  return aSize + ' octets'
}

/** Le schéma décrivant les colonnes produites, par type de fichier source. */
export const loadSchema = async (processFile: string): Promise<unknown[]> =>
  (await import(`./schemas/${processFile}.json`, { with: { type: 'json' } })).default

export default async (
  processingConfig: ProcessingConfig,
  tmpDir: string,
  axios: AxiosInstance,
  log: ProcessingContext<ProcessingConfig>['log'],
  patchConfig: ProcessingContext<ProcessingConfig>['patchConfig']
): Promise<void> => {
  const formData = new FormData()

  if (processingConfig.datasetMode === 'update') {
    await log.step('Mise à jour du jeu de données')
    if (processingConfig.forceUpdate) {
      await log.info('Mise à jour du schéma')
      formData.append('schema', JSON.stringify(await loadSchema(processingConfig.processFile)))
    }
  } else {
    await log.step('Création du jeu de données')
    formData.append('schema', JSON.stringify(await loadSchema(processingConfig.processFile)))
    formData.append('title', processingConfig.datasetTitle)
  }

  const filePath = outputFilePath(tmpDir, processingConfig.processFile)
  formData.append('file', fs.createReadStream(filePath), { filename: path.parse(filePath).base })

  const getLength = promisify(formData.getLength).bind(formData) as () => Promise<number>
  const contentLength = await getLength()
  await log.info(`Chargement de ${displayBytes(contentLength)}`)

  const dataset = (await axios({
    method: 'post',
    url: processingConfig.datasetMode === 'update'
      ? `api/v1/datasets/${processingConfig.dataset!.id}`
      : 'api/v1/datasets',
    data: formData,
    maxContentLength: Infinity,
    maxBodyLength: Infinity,
    headers: { ...formData.getHeaders(), 'content-length': contentLength }
  })).data

  if (processingConfig.datasetMode === 'update') {
    await log.info(`Jeu de données mis à jour, id="${dataset.id}", title="${dataset.title}"`)
  } else {
    await log.info(`Jeu de données créé, id="${dataset.id}", title="${dataset.title}"`)
    // sans ce basculement, le passage suivant créerait un second jeu de données
    await patchConfig({ datasetMode: 'update', dataset: { id: dataset.id, title: dataset.title } })
  }
}
