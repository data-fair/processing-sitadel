import fs from 'fs-extra'
import path from 'path'
import { promisify } from 'util'
import { Transform } from 'stream'
import pumpCb from 'pump'
import FormData from 'form-data'
import { parse } from 'csv-parse'
import { stringify } from 'csv-stringify'
import { stringify as stringifySync } from 'csv-stringify/sync'
import type { AxiosInstance } from 'axios'
import type { ProcessingContext } from '@data-fair/lib-common-types/processings.js'
import type { ProcessingConfig } from '#types/processingConfig/index.ts'
import { sourceFilePath } from './download.ts'

const pump = promisify(pumpCb) as (...streams: unknown[]) => Promise<void>

type Log = ProcessingContext<ProcessingConfig>['log']
type Row = Record<string, string | undefined>

/** Nom du fichier produit, dans le répertoire de travail du passage. */
export const outputFilePath = (tmpDir: string, processFile: string): string =>
  path.join(tmpDir, `sitadel-${processFile}.csv`)

// --- arrêt gracieux ---------------------------------------------------------
let shouldBeStopped = false
export const setShouldBeStopped = (v: boolean) => { shouldBeStopped = v }
export const isStopped = () => shouldBeStopped

// --- géométrie --------------------------------------------------------------

/** Distance en mètres entre deux points, formule de haversine. */
export const measure = (lat1: number, lon1: number, lat2: number, lon2: number): number => {
  const R = 6371 // rayon terrestre en km
  const dLat = lat2 * Math.PI / 180 - lat1 * Math.PI / 180
  const dLon = lon2 * Math.PI / 180 - lon1 * Math.PI / 180
  const a = Math.sin(dLat / 2) * Math.sin(dLat / 2) +
    Math.cos(lat1 * Math.PI / 180) * Math.cos(lat2 * Math.PI / 180) *
    Math.sin(dLon / 2) * Math.sin(dLon / 2)
  return R * (2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a))) * 1000
}

const sleep = (ms: number) => new Promise<void>((resolve) => { setTimeout(resolve, ms) })

/** Indice de confiance : écart entre la meilleure et la deuxième candidate. */
export const confidence = (min: number, second: number): string => {
  const percent = Math.round(100 * second / (min + second))
  return (percent < 25 ? '<25' : String(percent).padStart(3, '0')) + ' %'.padStart(2, '0')
}

// --- état d'un passage ------------------------------------------------------

interface RunState {
  /** l'en-tête n'est émis qu'une fois, sur le premier lot */
  geocodeHeaderSent: boolean
  outputColumns?: string[]
  sur: number
  premier: number
  geocode: number
  erreur: number
  moyReq: number
  sum: number
}

const newRunState = (): RunState => ({
  geocodeHeaderSent: false,
  outputColumns: undefined,
  sur: 0,
  premier: 0,
  geocode: 0,
  erreur: 0,
  moyReq: 0,
  sum: 0
})

// --- géocodage --------------------------------------------------------------

const ADDRESS_COLUMNS = ['ADR_NUM_TER', 'ADR_LIBVOIE_TER', 'ADR_LIEUDIT_TER', 'ADR_LOCALITE_TER']
const RESULT_COLUMNS = ['result_type', 'latitude', 'longitude']

/**
 * Complète la réponse du géocodeur lorsqu'il renvoie le fichier d'entrée tel
 * quel, sans les colonnes de résultat.
 */
export const ensureGeocodeColumns = (body: string): string => {
  const lines = body.split('\n')
  const header = lines[0]
  if (RESULT_COLUMNS.every(c => header.includes(c))) return body
  return lines
    .filter(line => line !== '')
    .map((line, i) => i === 0 ? line + ',' + RESULT_COLUMNS.join(',') : line + ',,,')
    .join('\n') + '\n'
}

const geocode = async (rows: Row[], state: RunState, axios: AxiosInstance, log: Log): Promise<string> => {
  await log.debug(`Géocodage de ${rows.length} éléments`)
  const start = Date.now()

  const form = new FormData()
  form.append('data', stringifySync(rows, { header: true }), 'filename')
  for (const c of ADDRESS_COLUMNS) form.append('columns', c)
  form.append('citycode', 'COMM')
  for (const c of RESULT_COLUMNS) form.append('result_columns', c)

  const response = await axios.post(
    'https://api-adresse.data.gouv.fr/search/csv/',
    form,
    { headers: { ...form.getHeaders() } }
  )

  await log.debug(`Géocodage réalisé en ${(Date.now() - start).toLocaleString('fr-FR')} ms`)

  const body = ensureGeocodeColumns(response.data)
  if (!state.geocodeHeaderSent) {
    state.geocodeHeaderSent = true
    return body
  }
  return body.substring(body.indexOf('\n') + 1)
}

const retryGeocode = async (maxRetries: number, rows: Row[], state: RunState, axios: AxiosInstance, log: Log): Promise<string> => {
  try {
    return await geocode(rows, state, axios, log)
  } catch (err) {
    const status = err as { status?: number, statusText?: string }
    if (maxRetries <= 0) {
      await log.error(`Impossible de joindre api-adresse.data.gouv.fr : ${status.status}, ${status.statusText}`)
      throw err
    }
    const ms = 60000 / maxRetries
    await log.warning(`Erreur ${status.status} sur api-adresse.data.gouv.fr : ${status.statusText}. Prochaine tentative dans ${ms.toFixed(0)} ms`)
    await sleep(ms)
    return await retryGeocode(maxRetries - 1, rows, state, axios, log)
  }
}

// --- rapprochement cadastral ------------------------------------------------

/**
 * Le code commune est déduit du numéro d'enregistrement, dont les 6 premiers
 * caractères le portent — sauf quand il commence par un zéro, où la colonne
 * COMM fait foi (cas de Paris, Lyon et Marseille).
 */
export const getCommCode = (item: Row, processFile: string): string => {
  const inseeCodeProp = {
    logements: 'NUM_DAU',
    locaux: 'NUM_DAU',
    amenager: 'NUM_PA',
    demolir: 'NUM_PD'
  }[processFile] as string
  const num = item[inseeCodeProp] ?? ''
  return num.charAt(0) === '0' ? num.slice(1, 6) : (item.COMM ?? '')
}

/**
 * Découpe la requête regex en morceaux tenant sous la limite de longueur d'URL.
 * Sitadel ne fournit pas le préfixe cadastral, d'où le joker `.{5}` qui couvre
 * préfixe et section ; la section est ensuite filtrée côté client.
 */
export const splitParcelQueries = (commCode: string, numbers: string[], breakAt: number): string[] => {
  const ecart = 185
  let request = ''
  let remaining = [...numbers]
  do {
    request += `/${commCode}.{5}(${remaining.slice(0, ecart).join('|')})/`
    remaining = remaining.slice(ecart)
  } while (remaining.length > ecart)
  if (remaining.length > 0) request += `/${commCode}.{5}(${remaining.slice(0, ecart).join('|')})/`

  const nextQuery = (str: string): { qs: string, rest: string } => {
    const indexes = [str.indexOf('/'), str.indexOf('('), str.indexOf('|')]
      .map(i => i === -1 ? Infinity : i)
    const firstIndex = Math.min(...indexes)
    const decal = str[firstIndex + 1] === '/' ? 2 : 1
    let tmp = str.slice(firstIndex + decal, breakAt)
    const lastValue = Math.max(tmp.lastIndexOf('|'), tmp.lastIndexOf(')'))
    tmp = tmp.substring(0, lastValue)
    if (tmp.startsWith(commCode)) tmp = tmp.substring(tmp.indexOf('(') + 1, lastValue)
    return {
      qs: `code:(/${commCode}.{5}(${tmp})/)`,
      rest: str.substring(firstIndex + 1 + lastValue, str.length)
    }
  }

  const queries: string[] = []
  while (request.length > breakAt) {
    const { qs, rest } = nextQuery(request)
    queries.push(qs)
    request = rest
  }
  if (request.length > 0) queries.push(nextQuery(request).qs)
  return queries
}

interface ParcelKeys { code: string, coord: string }

const getParcel = async (
  batch: Row[],
  state: RunState,
  keys: ParcelKeys,
  processingConfig: ProcessingConfig,
  axios: AxiosInstance,
  log: Log
): Promise<string> => {
  const commCode = getCommCode(batch[0], processingConfig.processFile)
  const uniqueNumbers = [...new Set(batch.map(e => (e.NUM_CADASTRE1 ?? '').replace(/\D/g, '').padStart(4, '0').slice(-4)))]
  const breakAt = processingConfig.urlLimit ?? 2000
  const queries = splitParcelQueries(commCode, uniqueNumbers, breakAt)

  if (queries.length > 1) {
    await log.debug(`${queries.length} requêtes pour couvrir les parcelles de ${batch[0].COMM}`)
  }

  const start = Date.now()
  const commParcels: Record<string, string>[] = []
  for (const qs of queries) {
    try {
      let page = (await axios.get(processingConfig.urlParcelData.href + '/lines', { params: { size: 10000, qs } })).data
      commParcels.push(...page.results)
      while (page.results.length === 10000) {
        page = (await axios.get(page.next)).data
        commParcels.push(...page.results)
      }
    } catch (err) {
      const e = err as { status?: number, statusText?: string }
      await log.error(`Erreur sur la commune ${batch[0].COMM} : ${e.status}, ${e.statusText}`)
      await log.error('Paramètres de requête ' + JSON.stringify({ size: 10000, qs }))
      throw err
    }
  }
  const duration = Date.now() - start
  state.moyReq += duration
  state.sum += 1

  const stats = { sur: 0, premier: 0, geocode: 0, erreur: 0 }
  const ret: Row[] = []

  for (const input of batch) {
    // les coordonnées du géocodeur ne servent qu'à départager, elles ne sont pas conservées
    const geo = { lat: input.latitude, lon: input.longitude, resultType: input.result_type }
    delete input.latitude
    delete input.longitude
    delete input.result_type

    for (const c of ADDRESS_COLUMNS) input[c] = (input[c] ?? '').replaceAll('\\\'', '\'')

    const setParcel = (elem: Record<string, string> | undefined, conf: string | undefined) => {
      if (!elem) {
        input.latitude = undefined
        input.longitude = undefined
        input.parcel_confidence = undefined
        input.parcelle = undefined
        return
      }
      const [lat, lon] = elem[keys.coord].split(',')
      input.latitude = parseFloat(lat).toFixed(6)
      input.longitude = parseFloat(lon).toFixed(6)
      input.parcel_confidence = conf
      input.parcelle = elem[keys.code]
    }

    /** Parcelle la plus proche du point géocodé, avec l'écart à la suivante. */
    const closest = (candidates: Record<string, string>[]) => {
      let min: number | undefined
      let second: number | undefined
      let best: Record<string, string> | undefined
      for (const elem of candidates) {
        const [lat, lon] = elem[keys.coord].split(',')
        const dist = measure(parseFloat(lat), parseFloat(lon), Number(geo.lat), Number(geo.lon))
        if (min === undefined || dist < min) {
          second = min
          min = dist
          best = elem
        } else if (second === undefined || dist < second) {
          second = dist
        }
      }
      return { best, min: min ?? 0, second: second ?? 0 }
    }

    const num = (input.NUM_CADASTRE1 ?? '').replace(/\D/g, '')
    if (num.length) {
      const candidates = commParcels.filter(e =>
        e[keys.code].match(new RegExp(`${commCode}.....${num.padStart(4, '0')}`)))
      const sameSection = candidates.filter(s => s[keys.code].substr(8, 2) === input.SEC_CADASTRE1)

      if (sameSection.length === 1) {
        setParcel(sameSection[0], '100 %')
        stats.sur++
      } else if (sameSection.length > 1) {
        const { best, min, second } = closest(sameSection)
        setParcel(best, confidence(min, second))
        stats.geocode++
      } else if (candidates.length === 1) {
        // une seule parcelle disponible, aucun doute possible
        setParcel(candidates[0], '100 %')
        stats.sur++
      } else if (candidates.length > 1 && (geo.resultType === 'housenumber' || geo.resultType === 'street')) {
        // le géocodeur est assez précis pour départager
        const { best, min, second } = closest(candidates)
        setParcel(best, confidence(min, second))
        stats.geocode++
      } else if (candidates.length > 1) {
        if (geo.lat === undefined) {
          const percent = Math.round(100 / candidates.length)
          setParcel(candidates[0], (percent < 25 ? '<25' : String(percent).padStart(3, '0')) + ' %'.padStart(2, '0'))
        } else {
          const { best, min, second } = closest(candidates)
          setParcel(best, confidence(min, second))
        }
        stats.premier++
      } else {
        setParcel(undefined, undefined)
        stats.erreur++
      }
    } else {
      setParcel(undefined, undefined)
      stats.erreur++
    }
    ret.push(input)
  }

  const sum = stats.sur + stats.geocode + stats.premier + stats.erreur
  await log.debug(`Commune ${batch[0].COMM}, ${batch.length} parcelle(s), ${commParcels.length} récupérées en ${duration.toLocaleString('fr-FR')} ms, Sûr : ${Math.round(stats.sur * 100 / sum)}%, Géocodé : ${Math.round(stats.geocode * 100 / sum)}%, Géocodé peu précis : ${Math.round(stats.premier * 100 / sum)}%, Non défini : ${Math.round(stats.erreur * 100 / sum)}%`)
  state.sur += stats.sur
  state.geocode += stats.geocode
  state.premier += stats.premier
  state.erreur += stats.erreur

  // les colonnes sont figées sur le premier lot puis imposées explicitement :
  // sans cela les lots suivants, sérialisés en positionnel, pourraient se décaler
  if (!state.outputColumns) {
    state.outputColumns = Object.keys(ret[0])
    return stringifySync(ret, { header: true, columns: state.outputColumns })
  }
  return stringifySync(ret, { header: false, columns: state.outputColumns })
}

// --- lecture de la source ---------------------------------------------------

/**
 * Ouvre le CSV téléchargé et applique le filtre départemental. Échoue si le
 * filtre ne laisse passer aucune ligne, plutôt que de publier un fichier vide.
 */
const readSource = async (processingConfig: ProcessingConfig, tmpDir: string, log: Log) => {
  const filePath = sourceFilePath(tmpDir, processingConfig.processFile)
  if (!await fs.pathExists(filePath)) throw new Error(`Fichier source introuvable : ${filePath}`)

  const departements = processingConfig.departements ?? []
  if (departements.length > 0) await log.info(`Filtre départemental : ${departements.join(', ')}`)

  let kept = 0
  const filter = new Transform({
    objectMode: true,
    transform (row: Row, _enc, next) {
      if (departements.length === 0 || departements.includes(row.DEP_CODE ?? '')) {
        kept++
        this.push(row)
      }
      next()
    },
    flush (next) {
      if (kept === 0) return next(new Error(departements.length ? `Aucune ligne pour le filtre ${departements.join(', ')}` : 'Fichier source vide'))
      next()
    }
  })

  return fs.createReadStream(filePath)
    .pipe(parse({ columns: true, delimiter: ';' }))
    .pipe(filter)
}

// --- pipeline ---------------------------------------------------------------

export default async (
  processingConfig: ProcessingConfig,
  tmpDir: string,
  axios: AxiosInstance,
  log: Log
): Promise<void> => {
  const state = newRunState()

  const schemaParcels = (await axios.get(processingConfig.urlParcelData.href + '/schema')).data
  const keys: ParcelKeys = { code: '', coord: '' }
  for (const prop of schemaParcels) {
    if (prop['x-refersTo'] === 'http://www.w3.org/2003/01/geo/wgs84_pos#lat_long') keys.coord = prop.key
    if (prop['x-refersTo'] === 'http://dbpedia.org/ontology/codeLandRegistry') keys.code = prop.key
  }
  if (!keys.code || !keys.coord) {
    throw new Error('Le jeu de données des parcelles ne porte pas les concepts « Code parcelle » et « Latitude / Longitude »')
  }

  await log.step('Traitement des fichiers')

  let geocodeBatch: Row[] = []
  let commBatch: Row[] = []
  let currComm: string | undefined

  await pump(
    await readSource(processingConfig, tmpDir, log),
    new Transform({
      objectMode: true,
      transform (row: Row, _enc, next) {
        if (isStopped()) return next()
        // le géocodeur casse sur les apostrophes non échappées
        for (const c of ADDRESS_COLUMNS) row[c] = (row[c] ?? '').replaceAll('\'', '\\\'')
        geocodeBatch.push(row)
        if (geocodeBatch.length < 10000) return next()
        const batch = geocodeBatch
        geocodeBatch = []
        retryGeocode(5, batch, state, axios, log).then(res => next(null, res), next)
      },
      flush (next) {
        if (geocodeBatch.length === 0 || isStopped()) return next()
        retryGeocode(5, geocodeBatch, state, axios, log).then(res => next(null, res), next)
      }
    }),
    parse({ columns: true, delimiter: ',' }),
    new Transform({
      objectMode: true,
      transform (row: Row, _enc, next) {
        if (isStopped()) return next()
        const comm = getCommCode(row, processingConfig.processFile)
        if (currComm === undefined || comm === currComm) {
          currComm = comm
          commBatch.push(row)
          return next()
        }
        const batch = commBatch
        currComm = comm
        commBatch = [row]
        getParcel(batch, state, keys, processingConfig, axios, log).then(res => next(null, res), next)
      },
      flush (next) {
        if (commBatch.length === 0 || isStopped()) return next()
        getParcel(commBatch, state, keys, processingConfig, axios, log).then(res => next(null, res), next)
      }
    }),
    parse({ columns: true, delimiter: ',' }),
    // réécriture finale : impose le quoting des chaînes, comme attendu par le
    // sniffing de data-fair (ne pas retirer, le typage des colonnes en dépend)
    stringify({ header: true, quoted_string: true }),
    fs.createWriteStream(outputFilePath(tmpDir, processingConfig.processFile))
  )

  const sum = state.sur + state.geocode + state.premier + state.erreur
  if (sum > 0) {
    await log.info(`Sûr : ${Math.round(state.sur * 100 / sum)}%, Géocodé : ${Math.round(state.geocode * 100 / sum)}%, Géocodé peu précis : ${Math.round(state.premier * 100 / sum)}%, Non défini : ${Math.round(state.erreur * 100 / sum)}%, Total : ${sum}`)
    await log.info(`Moyenne requête parcelles : ${Math.round(state.moyReq / state.sum)} ms`)
  }
}
