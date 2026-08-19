import { useEffect, useMemo, useState, type FormEvent } from 'react'
import { useNavigate } from 'react-router-dom'
import { CircleMarker, MapContainer, Polyline, TileLayer, Tooltip } from 'react-leaflet'
import 'leaflet/dist/leaflet.css'
import {
  Alert,
  AppBar,
  Box,
  Button,
  Chip,
  CircularProgress,
  Container,
  Divider,
  FormControl,
  Grid,
  InputLabel,
  LinearProgress,
  MenuItem,
  Paper,
  Select,
  Stack,
  Table,
  TableBody,
  TableCell,
  TableContainer,
  TableHead,
  TableRow,
  Toolbar,
  Typography,
} from '@mui/material'
import axios from 'axios'

import api, {
  ACCESS_TOKEN_KEY,
  API_BASE_URL,
  type CurrentUser,
  type RouteCancellationResponse,
  type RouteResponse,
  type RouteSegment,
  type TrafficEdge,
  type TrafficNode,
  type TrafficSnapshot,
  type TrafficStatus,
} from './api'

type GraphNode = TrafficNode
type GraphLink = TrafficEdge
type TripStatus = 'active' | 'arrived' | 'retrying'
type MotionStage = 'waiting_for_signal' | 'travelling'

type ActiveTrip = {
  currentLocation: number
  destination: number
  route: RouteResponse
  status: TripStatus
  motionStage: MotionStage
}

type RouteHistoryEntry = {
  currentLocation: number
  nextLocation: number
  route: number[]
  totalSeconds: number
  roadTravelSeconds: number
  signalWaitSeconds: number
  trafficVersion?: number
  lightPhase?: string
}

type TrafficHistoryPoint = {
  tick: number
  totalQueue: number
  trafficVersion: number
}

const INTERSECTIONS = Array.from({ length: 25 }, (_, node) => node)
const NODE_NAMES = [
  'North Gate', 'North Market', 'University', 'North Park', 'East Gate',
  'West Market', 'Civic Centre', 'Hospital District', 'Museum Row', 'East Market',
  'River West', 'Central Square', 'Emergency HQ', 'City Hall', 'River East',
  'South Market', 'Stadium', 'Tech Park', 'Garden Junction', 'South East',
  'West Depot', 'Old Town', 'Transit Hub', 'Lakeside', 'South Gate',
] as const
const MAP_VIEWBOX_WIDTH = 165
const MAP_VIEWBOX_HEIGHT = 100
const CITY_GRID_ROADS = INTERSECTIONS.flatMap((node) => {
  const row = Math.floor(node / 5)
  const column = node % 5
  return [
    ...(column < 4 ? [[node, node + 1] as const] : []),
    ...(row < 4 ? [[node, node + 5] as const] : []),
  ]
})
// One simulated second maps to one real second by default, keeping EV movement
// aligned with the one-second traffic-light ticks from intersection_agent.py.
// A deployment may lower this only when deliberately running a faster demo.
const EV_SECONDS_PER_ETA_SECOND = Math.max(
  0.01,
  Number(import.meta.env.VITE_EV_SECONDS_PER_ETA_SECOND ?? 1),
)
const RETRY_REQUEST_DELAY_MS = 1_000
const STATUS_POLL_MS = 3_000
type GeoCoordinate = [number, number]

// A geographic reference frame for the existing synthetic 5×5 operations
// grid. It is intentionally only a map overlay: node IDs, traffic values and
// route calculation continue to use the simulator's grid topology.
const COIMBATORE_GRID_COORDINATES: GeoCoordinate[] = [
  [11.0480, 76.9440], [11.0480, 76.9570], [11.0480, 76.9700], [11.0480, 76.9830], [11.0480, 76.9960],
  [11.0340, 76.9440], [11.0340, 76.9570], [11.0340, 76.9700], [11.0340, 76.9830], [11.0340, 76.9960],
  [11.0200, 76.9440], [11.0200, 76.9570], [11.0200, 76.9700], [11.0200, 76.9830], [11.0200, 76.9960],
  [11.0060, 76.9440], [11.0060, 76.9570], [11.0060, 76.9700], [11.0060, 76.9830], [11.0060, 76.9960],
  [10.9920, 76.9440], [10.9920, 76.9570], [10.9920, 76.9700], [10.9920, 76.9830], [10.9920, 76.9960],
]
const COIMBATORE_BOUNDS: [GeoCoordinate, GeoCoordinate] = [
  [10.9870, 76.9370],
  [11.0530, 77.0030],
]

function trafficWebSocketUrl(): string {
  const configured = import.meta.env.VITE_TRAFFIC_WS_URL
  if (configured) return configured

  try {
    const apiUrl = new URL(API_BASE_URL)
    const protocol = apiUrl.protocol === 'https:' ? 'wss:' : 'ws:'
    return `${protocol}//${apiUrl.host}/ws/traffic`
  } catch {
    return 'ws://localhost:8000/ws/traffic'
  }
}

const TRAFFIC_WS_URL = trafficWebSocketUrl()

function routeErrorMessage(error: unknown): string {
  if (axios.isAxiosError<{ detail?: string }>(error)) {
    return error.response?.data?.detail ?? 'Unable to calculate a priority route.'
  }
  return 'Unable to calculate a priority route. Please try again.'
}

function statusFromSnapshot(snapshot: TrafficSnapshot): TrafficStatus {
  return {
    source: snapshot.source ?? 'awaiting_mqtt',
    mqtt_connected: Boolean(snapshot.mqtt_connected),
    mqtt_error: snapshot.mqtt_error,
    traffic_available: Boolean(snapshot.traffic_available),
    traffic_stale: Boolean(snapshot.traffic_stale),
    traffic_age_seconds: snapshot.traffic_age_seconds,
    updated_at: snapshot.updated_at,
    generated_at: snapshot.generated_at,
    simulation_tick: snapshot.simulation_tick,
    traffic_version: snapshot.traffic_version ?? 0,
    active_preemptions: snapshot.active_preemptions ?? 0,
    reservation_control_ready: snapshot.reservation_control_ready ?? false,
    ingest_error: snapshot.ingest_error,
  }
}

function formatAge(seconds?: number | null): string {
  if (seconds === undefined || seconds === null) return 'waiting for data'
  if (seconds < 1) return 'just now'
  return `${seconds.toFixed(1)}s ago`
}

function mapCoordinate(node: number): { x: number, y: number } {
  const row = Math.floor(node / 5)
  const column = node % 5
  // Keep a small border around the virtual 5×5 street grid. The view box has
  // the same aspect ratio as its panel, avoiding the former empty side area.
  return {
    x: MAP_VIEWBOX_WIDTH * (0.10 + (column * 0.20)),
    y: MAP_VIEWBOX_HEIGHT * (0.10 + (row * 0.20)),
  }
}

function nodeName(node: number): string {
  return NODE_NAMES[node] ?? `Node ${node}`
}

function nodeDisplayName(node: number): string {
  return `${nodeName(node)} (#${node})`
}

function preemptionLabel(node: TrafficNode): string {
  const previousDirection = node.preempted_from_direction
  const previous = node.preempted_from_phase === 'YELLOW'
    ? `Y · ${previousDirection ?? '—'}`
    : previousDirection ?? 'Normal signal'
  const reserved = node.reserved_axis ?? node.active_direction ?? '—'
  return `${previous} → EV ${reserved}`
}

function signalWaitSeconds(route: RouteResponse): number {
  const segment = route.segments?.[0]
  return Math.max(0, segment?.signal_wait_seconds ?? segment?.signal_delay ?? 0)
}

function roadTravelSeconds(route: RouteResponse): number {
  const segment = route.segments?.[0]
  const routeLegs = Math.max(1, route.path.length - 1)
  const totalSeconds = segment?.travel_cost ?? route.eta_seconds / routeLegs
  const roadSeconds = segment?.road_travel_seconds ?? segment?.congestion_cost
  return Math.max(0, roadSeconds ?? totalSeconds - signalWaitSeconds(route))
}

function realTimeDelayMilliseconds(simulatedSeconds: number): number {
  return Math.max(0, simulatedSeconds * EV_SECONDS_PER_ETA_SECOND * 1_000)
}

function motionStageForRoute(route: RouteResponse): MotionStage {
  return signalWaitSeconds(route) > 0 ? 'waiting_for_signal' : 'travelling'
}

function latestSegment(route: RouteResponse): RouteSegment | undefined {
  return route.segments?.[0]
}

function reservationWindowLabel(segment?: RouteSegment): string | null {
  if (
    !segment ||
    segment.reservation_status !== 'granted' ||
    segment.reservation_start_time === undefined ||
    segment.reservation_start_time === null
  ) return null

  const localStart = new Date(segment.reservation_start_time * 1_000)
  const time = localStart.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' })
  const duration = segment.reservation_duration_seconds ?? 0
  return `FCFS signal slot ${time} for ${duration}s`
}

function telemetrySeverity(status: TrafficStatus | null): 'success' | 'warning' | 'error' | 'info' {
  if (!status) return 'info'
  if (status.traffic_stale) return 'warning'
  if (status.mqtt_connected) return 'success'
  return 'warning'
}

/** Live, authenticated React interface for administrators and EV drivers. */
export default function Dashboard() {
  const navigate = useNavigate()
  const [currentUser, setCurrentUser] = useState<CurrentUser | null>(null)
  const [traffic, setTraffic] = useState<TrafficSnapshot | null>(null)
  const [trafficStatus, setTrafficStatus] = useState<TrafficStatus | null>(null)
  const [socketConnected, setSocketConnected] = useState(false)
  const [start, setStart] = useState(0)
  const [end, setEnd] = useState(24)
  const [routeError, setRouteError] = useState<string | null>(null)
  const [isRouting, setIsRouting] = useState(false)
  const [trip, setTrip] = useState<ActiveTrip | null>(null)
  const [isReplanning, setIsReplanning] = useState(false)
  const [routeHistory, setRouteHistory] = useState<RouteHistoryEntry[]>([])
  const [trafficHistory, setTrafficHistory] = useState<TrafficHistoryPoint[]>([])

  const isAdmin = currentUser?.role === 'admin'
  const currentLocation = trip?.currentLocation ?? start
  const isTripInProgress = Boolean(trip && trip.status !== 'arrived')

  const graphData = useMemo<{ nodes: GraphNode[]; links: GraphLink[] }>(
    () => ({
      nodes: (traffic?.nodes ?? []).map((node) => ({ ...node })),
      links: (traffic?.edges ?? []).map((edge) => ({ ...edge })),
    }),
    [traffic],
  )

  const congestionTotals = useMemo(() => {
    if (!traffic?.traffic_available) return { clear: 0, moderate: 0, heavy: 0 }
    const nodes = traffic?.nodes ?? []
    return nodes.reduce(
      (totals, node) => {
        if (node.flush_time >= 18) totals.heavy += 1
        else if (node.flush_time >= 10) totals.moderate += 1
        else totals.clear += 1
        return totals
      },
      { clear: 0, moderate: 0, heavy: 0 },
    )
  }, [traffic])

  useEffect(() => {
    let active = true
    api.get<CurrentUser>('/api/me')
      .then((response) => {
        if (active) setCurrentUser(response.data)
      })
      .catch(() => {
        localStorage.removeItem(ACCESS_TOKEN_KEY)
        navigate('/login', { replace: true })
      })
    return () => { active = false }
  }, [navigate])

  useEffect(() => {
    if (!currentUser || isAdmin) return undefined

    let active = true
    const fetchStatus = () => {
      api.get<TrafficStatus>('/api/traffic/status')
        .then((response) => {
          if (active) setTrafficStatus(response.data)
        })
        .catch(() => {
          // A route request will show the actionable server error; avoid
          // replacing it with a noisy background polling failure.
        })
    }
    fetchStatus()
    const timer = window.setInterval(fetchStatus, STATUS_POLL_MS)
    return () => {
      active = false
      window.clearInterval(timer)
    }
  }, [currentUser, isAdmin])

  useEffect(() => {
    if (!isAdmin) return undefined

    let socket: WebSocket | undefined
    let reconnectTimer: number | undefined
    let disposed = false

    const recordTrafficHistory = (snapshot: TrafficSnapshot) => {
      if (!snapshot.traffic_available || snapshot.simulation_tick === undefined) return
      const totalQueue = snapshot.nodes.reduce(
        (total, node) => total + (node.queue_length ?? 0),
        0,
      )
      setTrafficHistory((history) => {
        const latest = history.at(-1)
        if (latest?.trafficVersion === snapshot.traffic_version) return history
        return [
          ...history,
          {
            tick: snapshot.simulation_tick ?? 0,
            totalQueue,
            trafficVersion: snapshot.traffic_version ?? 0,
          },
        ].slice(-30)
      })
    }

    const loadFallbackSnapshot = () => {
      api.get<TrafficSnapshot>('/api/traffic')
        .then((response) => {
          if (!disposed) {
            setTraffic(response.data)
            setTrafficStatus(statusFromSnapshot(response.data))
            recordTrafficHistory(response.data)
          }
        })
        .catch(() => undefined)
    }

    const connect = () => {
      const token = localStorage.getItem(ACCESS_TOKEN_KEY) ?? ''
      const connection = new WebSocket(`${TRAFFIC_WS_URL}?token=${encodeURIComponent(token)}`)
      socket = connection
      connection.onopen = () => {
        if (disposed) {
          connection.close()
          return
        }
        setSocketConnected(true)
      }
      connection.onmessage = (event) => {
        try {
          const snapshot = JSON.parse(event.data) as TrafficSnapshot
          if (!disposed) {
            setTraffic(snapshot)
            setTrafficStatus(statusFromSnapshot(snapshot))
            recordTrafficHistory(snapshot)
          }
        } catch {
          // Ignore one bad server push; the next snapshot is independent.
        }
      }
      connection.onclose = () => {
        if (disposed) return
        setSocketConnected(false)
        loadFallbackSnapshot()
        reconnectTimer = window.setTimeout(connect, 2_000)
      }
      connection.onerror = () => connection.close()
    }

    loadFallbackSnapshot()
    connect()
    return () => {
      disposed = true
      if (reconnectTimer !== undefined) window.clearTimeout(reconnectTimer)
      // In React Strict Mode a newly created socket may still be connecting.
      // Close it after it opens, preventing the browser's misleading warning.
      if (socket?.readyState === WebSocket.CONNECTING) {
        socket.onopen = () => socket?.close()
      } else {
        socket?.close()
      }
    }
  }, [isAdmin])

  useEffect(() => {
    if (isAdmin || !trip || trip.status === 'arrived') return undefined

    let disposed = false
    const movementTimer = window.setTimeout(async () => {
      const movingRoute = trip.route
      if (trip.status !== 'retrying' && trip.motionStage === 'waiting_for_signal') {
        // The ambulance does not leave the source node while the selected
        // movement is red/yellow. Its wait is already part of the route ETA.
        setTrip((previous) => previous && {
          ...previous,
          motionStage: 'travelling',
        })
        return
      }

      const nextIntersection = trip.status === 'retrying'
        ? trip.currentLocation
        : movingRoute.path[1]
      if (nextIntersection === undefined) {
        setTrip((previous) => previous && { ...previous, status: 'arrived' })
        return
      }

      setIsReplanning(true)
      setRouteError(null)
      try {
        // A retry remains at the current intersection. Otherwise the vehicle
        // has completed the permitted road leg and reroutes from the new node.
        const response = await api.post<RouteResponse>('/api/route', {
          start: nextIntersection,
          end: trip.destination,
        })
        if (disposed) return

        if (trip.status !== 'retrying') {
          const segment = latestSegment(movingRoute)
          setRouteHistory((history) => [
            ...history,
            {
              currentLocation: trip.currentLocation,
              nextLocation: nextIntersection,
              route: movingRoute.path,
              totalSeconds: segment?.travel_cost ?? 0,
              roadTravelSeconds: roadTravelSeconds(movingRoute),
              signalWaitSeconds: signalWaitSeconds(movingRoute),
              trafficVersion: movingRoute.traffic_version,
              lightPhase: segment?.source_light_phase,
            },
          ])
        }

        setStart(nextIntersection)
        setTrip({
          currentLocation: nextIntersection,
          destination: trip.destination,
          route: response.data,
          status: response.data.path.length <= 1 ? 'arrived' : 'active',
          motionStage: motionStageForRoute(response.data),
        })
        setTrafficStatus((previous) => previous && {
          ...previous,
          traffic_version: response.data.traffic_version ?? previous.traffic_version,
          traffic_age_seconds: response.data.traffic_age_seconds ?? previous.traffic_age_seconds,
          source: response.data.traffic_source ?? previous.source,
        })
      } catch (error) {
        if (!disposed) {
          setRouteError(routeErrorMessage(error))
          setTrip((previous) => previous && {
            ...previous,
            currentLocation: nextIntersection,
            route: { eta_seconds: 0, path: [nextIntersection] },
            status: 'retrying',
            motionStage: 'waiting_for_signal',
          })
        }
      } finally {
        if (!disposed) setIsReplanning(false)
      }
    }, trip.status === 'retrying'
      ? RETRY_REQUEST_DELAY_MS
      : realTimeDelayMilliseconds(
          trip.motionStage === 'waiting_for_signal'
            ? signalWaitSeconds(trip.route)
            : roadTravelSeconds(trip.route),
        ))

    return () => {
      disposed = true
      window.clearTimeout(movementTimer)
    }
  }, [isAdmin, trip])

  const submitRoute = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault()
    setRouteError(null)
    if (start === end) {
      setRouteError('Current location and destination must be different.')
      return
    }

    setIsRouting(true)
    try {
      const response = await api.post<RouteResponse>('/api/route', { start, end })
      setRouteHistory([])
      setTrip({
        currentLocation: start,
        destination: end,
        route: response.data,
        status: response.data.path.length <= 1 ? 'arrived' : 'active',
        motionStage: motionStageForRoute(response.data),
      })
      setTrafficStatus((previous) => previous && {
        ...previous,
        traffic_version: response.data.traffic_version ?? previous.traffic_version,
        traffic_age_seconds: response.data.traffic_age_seconds ?? previous.traffic_age_seconds,
        source: response.data.traffic_source ?? previous.source,
      })
    } catch (error) {
      setRouteError(routeErrorMessage(error))
    } finally {
      setIsRouting(false)
    }
  }

  const logout = () => {
    localStorage.removeItem(ACCESS_TOKEN_KEY)
    navigate('/login', { replace: true })
  }

  const cancelTrip = () => {
    const shouldReleaseReservations = Boolean(trip && trip.status !== 'arrived')
    setTrip(null)
    setRouteHistory([])
    setRouteError(null)
    setIsReplanning(false)
    if (shouldReleaseReservations) {
      // The server identifies the EV from the JWT, so a client cannot cancel
      // another driver's slots. Do not keep a cancelled trip visually active
      // while the MQTT cancellation acknowledgement travels to the edge.
      void api.post<RouteCancellationResponse>('/api/route/cancel')
        .catch(() => {
          setRouteError(
            'Trip ended locally, but the reservation release could not be confirmed. It will expire at the intersection if MQTT remains unavailable.',
          )
        })
    }
  }

  if (!currentUser) {
    return (
      <Box className="dashboard-loading">
        <CircularProgress />
      </Box>
    )
  }

  const statusLabel = isAdmin
    ? socketConnected
      ? trafficStatus?.traffic_stale ? 'Traffic feed stale' : 'Live city feed'
      : 'Reconnecting feed…'
    : trafficStatus?.traffic_stale
      ? 'Traffic feed unavailable'
      : 'EV driver'

  return (
    <Box className="dashboard-shell">
      <AppBar className="dashboard-appbar" color="transparent" elevation={0} position="static">
        <Toolbar>
          <Box sx={{ flexGrow: 1 }}>
            <Typography color="text.primary" sx={{ fontWeight: 800, letterSpacing: '-0.03em' }} variant="h6">
              City Traffic Command
            </Typography>
            <Typography color="text.secondary" variant="caption">
              {isAdmin ? 'Operations monitoring' : 'Emergency vehicle routing'}
            </Typography>
          </Box>
          <Chip
            color={telemetrySeverity(trafficStatus)}
            label={statusLabel}
            size="small"
            sx={{ mr: 1.5 }}
          />
          <Button color="inherit" onClick={logout}>Sign out</Button>
        </Toolbar>
      </AppBar>

      <Container maxWidth="xl" sx={{ py: { xs: 2, md: 4 } }}>
        {isAdmin ? (
          <AdminMonitoringView
            congestionTotals={congestionTotals}
          graphData={graphData}
          trafficHistory={trafficHistory}
          traffic={traffic}
            trafficStatus={trafficStatus}
          />
        ) : (
          <DriverRoutingView
            currentLocation={currentLocation}
            end={end}
            isReplanning={isReplanning}
            isRouting={isRouting}
            isTripInProgress={isTripInProgress}
            onCancel={cancelTrip}
            onEndChange={setEnd}
            onStartChange={(node) => {
              setStart(node)
              setTrip(null)
              setRouteHistory([])
              setRouteError(null)
            }}
            onSubmit={submitRoute}
            routeError={routeError}
            routeHistory={routeHistory}
            start={start}
            trafficStatus={trafficStatus}
            trip={trip}
          />
        )}
      </Container>
    </Box>
  )
}

function StatusMetric({ label, value, tone = 'default' }: {
  label: string
  value: string | number
  tone?: 'default' | 'success' | 'warning' | 'error'
}) {
  const colours = {
    default: 'text.primary',
    success: '#15803d',
    warning: '#b45309',
    error: '#b91c1c',
  }
  return (
    <Paper className="status-metric" elevation={0}>
      <Typography color="text.secondary" variant="caption">{label}</Typography>
      <Typography color={colours[tone]} sx={{ fontWeight: 800, mt: 0.5 }} variant="h6">
        {value}
      </Typography>
    </Paper>
  )
}

function LiveQueueChart({ samples }: { samples: TrafficHistoryPoint[] }) {
  const width = 720
  const height = 190
  const padding = { top: 18, right: 20, bottom: 30, left: 52 }
  const maxQueue = Math.max(20, ...samples.map((sample) => sample.totalQueue))
  const plotWidth = width - padding.left - padding.right
  const plotHeight = height - padding.top - padding.bottom
  const pointFor = (sample: TrafficHistoryPoint, index: number) => ({
    x: padding.left + (samples.length <= 1 ? 0 : (index / (samples.length - 1)) * plotWidth),
    y: padding.top + plotHeight - ((sample.totalQueue / maxQueue) * plotHeight),
  })
  const points = samples.map(pointFor)
  const line = points.map((point) => `${point.x},${point.y}`).join(' ')
  const area = points.length > 0
    ? `${padding.left},${padding.top + plotHeight} ${line} ${points.at(-1)?.x},${padding.top + plotHeight}`
    : ''
  const latest = samples.at(-1)

  return (
    <Paper className="traffic-trend-panel" elevation={0}>
      <Box className="panel-heading">
        <Box>
          <Typography sx={{ fontWeight: 750 }} variant="h6">Live network queue trend</Typography>
          <Typography color="text.secondary" variant="body2">Total queued vehicles across the city · latest 30 simulator updates</Typography>
        </Box>
        <Chip color="primary" label={latest ? `${latest.totalQueue} vehicles now` : 'Collecting data'} size="small" variant="outlined" />
      </Box>
      <Box sx={{ px: { xs: 1.5, md: 3 }, pb: 2.5 }}>
        {samples.length < 2 ? (
          <LinearProgress aria-label="Collecting live queue history" />
        ) : (
          <svg aria-label="Total city queue trend over recent simulator updates" className="traffic-trend-chart" role="img" viewBox={`0 0 ${width} ${height}`}>
            <line className="traffic-trend-axis" x1={padding.left} x2={padding.left} y1={padding.top} y2={padding.top + plotHeight} />
            <line className="traffic-trend-axis" x1={padding.left} x2={width - padding.right} y1={padding.top + plotHeight} y2={padding.top + plotHeight} />
            <line className="traffic-trend-guide" x1={padding.left} x2={width - padding.right} y1={padding.top + (plotHeight / 2)} y2={padding.top + (plotHeight / 2)} />
            <polygon className="traffic-trend-area" points={area} />
            <polyline className="traffic-trend-line" points={line} />
            {points.map((point, index) => (
              <circle className="traffic-trend-point" cx={point.x} cy={point.y} key={samples[index].trafficVersion} r="2.8" />
            ))}
            <text className="traffic-trend-label" x={padding.left - 8} y={padding.top + 4} textAnchor="end">{maxQueue}</text>
            <text className="traffic-trend-label" x={padding.left - 8} y={padding.top + plotHeight + 4} textAnchor="end">0</text>
            <text className="traffic-trend-label" x={(padding.left + width - padding.right) / 2} y={height - 5} textAnchor="middle">Recent simulator updates →</text>
          </svg>
        )}
      </Box>
    </Paper>
  )
}

/** Renders the existing simulator graph as vector layers over central Coimbatore. */
function CoimbatoreTrafficMap({ graphData }: { graphData: { nodes: GraphNode[]; links: GraphLink[] } }) {
  return (
    <MapContainer
      attributionControl
      bounds={COIMBATORE_BOUNDS}
      className="city-map-leaflet"
      maxZoom={18}
      minZoom={12}
      scrollWheelZoom={false}
      zoomControl
    >
      <TileLayer
        attribution={'&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors'}
        maxZoom={19}
        url="https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png"
      />
      {graphData.links.map((edge, index) => {
        const source = COIMBATORE_GRID_COORDINATES[edge.source]
        const target = COIMBATORE_GRID_COORDINATES[edge.target]
        if (!source || !target) return null
        return (
          <Polyline
            key={`${edge.source}-${edge.target}-${index}`}
            pathOptions={{ color: '#1e3a8a', opacity: 0.68, weight: 3 }}
            positions={[source, target]}
          >
            <Tooltip className="traffic-map-road-tooltip" sticky>
              {edge.direction ?? 'Road'} movement · average cost {edge.weight.toFixed(1)}s
            </Tooltip>
          </Polyline>
        )
      })}
      {graphData.nodes.map((node) => {
        const position = COIMBATORE_GRID_COORDINATES[node.id]
        if (!position) return null
        return (
          <CircleMarker
            center={position}
            key={node.id}
            pathOptions={{
              color: node.preemption_active ? '#1d4ed8' : '#ffffff',
              fillColor: node.color,
              fillOpacity: 1,
              weight: node.preemption_active ? 4 : 2.5,
            }}
            radius={node.preemption_active ? 10 : 8}
          >
            <Tooltip className="traffic-map-label" direction="top" offset={[0, -8]} permanent>
              <strong>{node.label}</strong><span>#{node.id} · {node.flush_time.toFixed(1)}s</span>
            </Tooltip>
          </CircleMarker>
        )
      })}
    </MapContainer>
  )
}

function AdminMonitoringView({
  congestionTotals,
  graphData,
  trafficHistory,
  traffic,
  trafficStatus,
}: {
  congestionTotals: { clear: number; moderate: number; heavy: number }
  graphData: { nodes: GraphNode[]; links: GraphLink[] }
  trafficHistory: TrafficHistoryPoint[]
  traffic: TrafficSnapshot | null
  trafficStatus: TrafficStatus | null
}) {
  const telemetryError = trafficStatus?.ingest_error ?? trafficStatus?.mqtt_error
  const staleMessage = !trafficStatus?.traffic_available
    ? 'Waiting for the intersection simulator to publish its first complete 25-node snapshot.'
    : trafficStatus?.traffic_stale
      ? `The latest simulator snapshot is ${formatAge(trafficStatus.traffic_age_seconds)}. Routing is paused until fresh data arrives.`
      : null

  return (
    <Stack spacing={3}>
      <Box>
        <Typography sx={{ fontWeight: 800, letterSpacing: '-0.03em' }} variant="h4">
          City network monitor
        </Typography>
        <Typography color="text.secondary" sx={{ mt: 0.5 }}>
          Live signal, queue, and congestion telemetry from the 5×5 intersection grid.
        </Typography>
      </Box>

      {staleMessage && <Alert severity="warning">{staleMessage}</Alert>}
      {telemetryError && <Alert severity="error">{telemetryError}</Alert>}

      <Grid container spacing={2}>
        <Grid size={{ xs: 6, md: 3 }}>
          <StatusMetric label="MQTT broker" tone={trafficStatus?.mqtt_connected ? 'success' : 'warning'} value={trafficStatus?.mqtt_connected ? 'Connected' : 'Reconnecting'} />
        </Grid>
        <Grid size={{ xs: 6, md: 3 }}>
          <StatusMetric label="Snapshot age" tone={trafficStatus?.traffic_stale ? 'warning' : 'success'} value={formatAge(trafficStatus?.traffic_age_seconds)} />
        </Grid>
        <Grid size={{ xs: 6, md: 3 }}>
          <StatusMetric label="Simulation tick" value={trafficStatus?.simulation_tick ?? '—'} />
        </Grid>
        <Grid size={{ xs: 6, md: 3 }}>
          <StatusMetric label="Traffic revision" value={`v${trafficStatus?.traffic_version ?? 0}`} />
        </Grid>
        <Grid size={{ xs: 6, md: 3 }}>
          <StatusMetric
            label="EV green waves"
            tone={(trafficStatus?.active_preemptions ?? 0) > 0 ? 'success' : 'default'}
            value={trafficStatus?.active_preemptions ?? 0}
          />
        </Grid>
      </Grid>

      <LiveQueueChart samples={trafficHistory} />

      <Grid container spacing={3}>
        <Grid size={{ xs: 12, lg: 8 }}>
          <Paper className="graph-panel" elevation={0}>
            <Box className="panel-heading">
              <Box>
                <Typography sx={{ fontWeight: 750 }} variant="h6">Live city map</Typography>
                <Typography color="text.secondary" variant="body2">
                  Synthetic live network over a Central Coimbatore reference map. Node colour uses the current STGNN-smoothed queue-flush prediction.
                </Typography>
              </Box>
              <Chip label={trafficStatus?.source === 'mqtt' ? 'MQTT source' : 'Waiting for MQTT'} size="small" variant="outlined" />
            </Box>
            {!traffic && <LinearProgress />}
            <Box className="city-map-canvas">
              <CoimbatoreTrafficMap graphData={graphData} />
            </Box>
            <Stack className="graph-legend" direction="row" spacing={2}>
              <LegendItem colour="#22c55e" label={`Clear (${congestionTotals.clear})`} />
              <LegendItem colour="#f59e0b" label={`Moderate (${congestionTotals.moderate})`} />
              <LegendItem colour="#ef4444" label={`Heavy (${congestionTotals.heavy})`} />
            </Stack>
          </Paper>
        </Grid>

        <Grid size={{ xs: 12, lg: 4 }}>
          <Paper className="telemetry-panel" elevation={0}>
            <Box className="panel-heading">
              <Box>
                <Typography sx={{ fontWeight: 750 }} variant="h6">Intersection telemetry</Typography>
                <Typography color="text.secondary" variant="body2">Latest values received by FastAPI.</Typography>
              </Box>
            </Box>
            <TableContainer sx={{ maxHeight: 510 }}>
              <Table size="small" stickyHeader>
                <TableHead>
                  <TableRow>
                    <TableCell>Node</TableCell>
                    <TableCell align="right">Queue</TableCell>
                    <TableCell align="right">Flush</TableCell>
                    <TableCell>Signal</TableCell>
                  </TableRow>
                </TableHead>
                <TableBody>
                  {(traffic?.nodes ?? []).map((node) => (
                    <TableRow hover key={node.id}>
                      <TableCell>{nodeDisplayName(node.id)}</TableCell>
                      <TableCell align="right">{node.queue_length ?? '—'}</TableCell>
                      <TableCell align="right">{node.flush_time.toFixed(1)}s</TableCell>
                      <TableCell>
                        <Chip
                          color={node.preemption_active ? 'primary' : node.light_phase === 'YELLOW' ? 'warning' : 'success'}
                          label={node.preemption_active
                            ? preemptionLabel(node)
                            : node.light_phase === 'YELLOW'
                              ? `Y · ${node.active_direction}`
                              : node.active_direction ?? '—'}
                          size="small"
                          variant="outlined"
                        />
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            </TableContainer>
          </Paper>
        </Grid>
      </Grid>
    </Stack>
  )
}

function LegendItem({ colour, label }: { colour: string; label: string }) {
  return (
    <Stack direction="row" spacing={0.75} sx={{ alignItems: 'center' }}>
      <Box sx={{ backgroundColor: colour, borderRadius: '50%', height: 9, width: 9 }} />
      <Typography color="text.secondary" variant="caption">{label}</Typography>
    </Stack>
  )
}

/** A small visual companion to the existing textual live-trip status. */
function EvTripMap({ trip }: { trip: ActiveTrip }) {
  const nextNode = trip.status === 'active' ? trip.route.path[1] : undefined
  const currentPoint = mapCoordinate(trip.currentLocation)
  const destinationPoint = mapCoordinate(trip.destination)
  const isTravelling = trip.status === 'active' && trip.motionStage === 'travelling' && nextNode !== undefined
  const nextPoint = nextNode === undefined ? currentPoint : mapCoordinate(nextNode)
  const animationDuration = Math.max(400, realTimeDelayMilliseconds(roadTravelSeconds(trip.route)))
  const routePoints = trip.route.path.map((node) => {
    const point = mapCoordinate(node)
    return `${point.x},${point.y}`
  }).join(' ')

  return (
    <Box sx={{ mt: 2.5 }}>
      <Box sx={{ alignItems: 'center', display: 'flex', justifyContent: 'space-between', mb: 1 }}>
        <Typography sx={{ fontWeight: 750 }} variant="subtitle1">Ambulance movement</Typography>
        <Typography color="text.secondary" variant="caption">
          {trip.status === 'arrived'
            ? 'Destination reached'
            : isTravelling
              ? `Moving to ${nodeDisplayName(nextNode)}`
              : `At ${nodeDisplayName(trip.currentLocation)}`}
        </Typography>
      </Box>
      <Box
        aria-label={`Virtual city map: ambulance at ${nodeDisplayName(trip.currentLocation)}`}
        className="ev-trip-map"
        role="img"
      >
          <svg aria-hidden="true" viewBox={`0 0 ${MAP_VIEWBOX_WIDTH} ${MAP_VIEWBOX_HEIGHT}`}>
          {CITY_GRID_ROADS.map(([source, target]) => {
            const from = mapCoordinate(source)
            const to = mapCoordinate(target)
            return (
              <line
                className="ev-trip-map-road"
                key={`${source}-${target}`}
                x1={from.x}
                x2={to.x}
                y1={from.y}
                y2={to.y}
              />
            )
          })}
          {trip.route.path.length > 1 && (
            <polyline className="ev-trip-map-route" points={routePoints} />
          )}
          {INTERSECTIONS.map((node) => {
            const point = mapCoordinate(node)
            const isCurrent = node === trip.currentLocation
            const isDestination = node === trip.destination
            const isOnRoute = trip.route.path.includes(node)
            return (
              <circle
                className={isDestination ? 'ev-trip-map-node destination' : isCurrent ? 'ev-trip-map-node current' : isOnRoute ? 'ev-trip-map-node route' : 'ev-trip-map-node'}
                cx={point.x}
                cy={point.y}
                key={node}
                r={isDestination || isCurrent ? 3.7 : 2.1}
              />
            )
          })}
          <text className="ev-trip-map-label" x={destinationPoint.x} y={destinationPoint.y + 1.2}>D</text>
          {isTravelling ? (
            <g className="ev-trip-map-ambulance" key={`moving-${trip.currentLocation}-${nextNode}`}>
              <animateTransform
                attributeName="transform"
                dur={`${animationDuration}ms`}
                fill="freeze"
                from={`${currentPoint.x} ${currentPoint.y}`}
                to={`${nextPoint.x} ${nextPoint.y}`}
                type="translate"
              />
              <text dominantBaseline="central" fontSize="6.5" textAnchor="middle" x="0" y="0">🚑</text>
            </g>
          ) : (
            <g className="ev-trip-map-ambulance" transform={`translate(${currentPoint.x} ${currentPoint.y})`}>
              <text dominantBaseline="central" fontSize="6.5" textAnchor="middle" x="0" y="0">🚑</text>
            </g>
          )}
        </svg>
      </Box>
      <Typography color="text.secondary" sx={{ display: 'block', mt: 1 }} variant="caption">
        Blue route is recalculated at every intersection. The ambulance waits at a signal, then moves along the highlighted next road leg.
      </Typography>
    </Box>
  )
}

function DriverRoutingView({
  currentLocation,
  end,
  isReplanning,
  isRouting,
  isTripInProgress,
  onCancel,
  onEndChange,
  onStartChange,
  onSubmit,
  routeError,
  routeHistory,
  start,
  trafficStatus,
  trip,
}: {
  currentLocation: number
  end: number
  isReplanning: boolean
  isRouting: boolean
  isTripInProgress: boolean
  onCancel: () => void
  onEndChange: (node: number) => void
  onStartChange: (node: number) => void
  onSubmit: (event: FormEvent<HTMLFormElement>) => void
  routeError: string | null
  routeHistory: RouteHistoryEntry[]
  start: number
  trafficStatus: TrafficStatus | null
  trip: ActiveTrip | null
}) {
  const upcomingSegment = trip ? latestSegment(trip.route) : undefined
  const upcomingReservation = reservationWindowLabel(upcomingSegment)
  const grantedReservations = trip?.route.reservations?.filter((reservation) => reservation.granted).length ?? 0
  const completedTripSeconds = routeHistory.reduce(
    (total, entry) => total + entry.totalSeconds,
    0,
  )
  const projectedTripSeconds = completedTripSeconds + (trip?.route.eta_seconds ?? 0)
  const telemetryMessage = trafficStatus?.traffic_stale
    ? 'Live traffic is stale. New route requests will resume when the intersection feed is fresh.'
    : !trafficStatus?.reservation_control_ready
      ? 'Live traffic is available, but the intersection reservation controller is still starting. Restart the updated intersection agent if this does not clear.'
    : `Live routing telemetry: ${trafficStatus?.source ?? 'connecting'} · ${formatAge(trafficStatus?.traffic_age_seconds)}.`

  return (
    <Grid container spacing={3}>
      <Grid size={{ xs: 12, lg: 5 }}>
        <Paper className="route-form-panel" elevation={0}>
          <Typography sx={{ fontWeight: 800 }} variant="h5">Emergency route</Typography>
          <Typography color="text.secondary" sx={{ mt: 0.75 }} variant="body2">
            The vehicle requests a fresh shortest route after every intersection, using the latest live traffic and signal state.
          </Typography>

          <Alert severity={telemetrySeverity(trafficStatus)} sx={{ mt: 2.5 }}>
            {telemetryMessage}
          </Alert>

          <Box component="form" onSubmit={onSubmit} sx={{ mt: 2 }}>
            <FormControl fullWidth margin="normal">
              <InputLabel id="start-node-label">Current location</InputLabel>
              <Select
                disabled={isTripInProgress}
                label="Current location"
                labelId="start-node-label"
                onChange={(event) => onStartChange(Number(event.target.value))}
                value={start}
              >
                {INTERSECTIONS.map((node) => <MenuItem key={node} value={node}>{nodeDisplayName(node)}</MenuItem>)}
              </Select>
            </FormControl>
            <FormControl fullWidth margin="normal">
              <InputLabel id="end-node-label">Destination</InputLabel>
              <Select
                disabled={isTripInProgress}
                label="Destination"
                labelId="end-node-label"
                onChange={(event) => onEndChange(Number(event.target.value))}
                value={end}
              >
                {INTERSECTIONS.map((node) => <MenuItem key={node} value={node}>{nodeDisplayName(node)}</MenuItem>)}
              </Select>
            </FormControl>
            <Button disabled={isRouting || isTripInProgress || !trafficStatus?.reservation_control_ready} fullWidth size="large" sx={{ mt: 2 }} type="submit" variant="contained">
              {isRouting
                ? 'Calculating live route…'
                : isTripInProgress
                  ? 'Trip in progress'
                  : !trafficStatus?.reservation_control_ready
                    ? 'Waiting for signal controller…'
                    : 'Start emergency trip'}
            </Button>
            {isTripInProgress && (
              <Button color="inherit" fullWidth onClick={onCancel} sx={{ mt: 1 }} variant="text">
                End active trip
              </Button>
            )}
          </Box>
          {routeError && <Alert severity="error" sx={{ mt: 2 }}>{routeError}</Alert>}
        </Paper>
      </Grid>

      <Grid size={{ xs: 12, lg: 7 }}>
        <Paper className="trip-panel" elevation={0}>
          <Box className="panel-heading">
            <Box>
              <Typography sx={{ fontWeight: 800 }} variant="h5">Live trip status</Typography>
              <Typography color="text.secondary" variant="body2">
                Position updates when the vehicle reaches each intersection.
              </Typography>
            </Box>
            <Chip color={trip?.status === 'arrived' ? 'success' : 'primary'} label={`Current: ${nodeDisplayName(currentLocation)}`} />
          </Box>

          <Divider />

          {!trip ? (
            <Alert severity="info" sx={{ mt: 3 }}>
              Choose the ambulance’s current location and destination, then start the trip. The route will be recalculated at every junction.
            </Alert>
          ) : (
            <Stack spacing={2.5} sx={{ mt: 3 }}>
              <Alert severity={trip.status === 'arrived' ? 'success' : 'info'}>
                {trip.status === 'arrived'
                  ? `Destination reached: ${nodeDisplayName(trip.destination)}.`
                  : trip.status === 'retrying' || isReplanning
                    ? 'Reached an intersection. Requesting a fresh path from the current position…'
                    : trip.motionStage === 'waiting_for_signal'
                      ? `Waiting at ${nodeDisplayName(trip.currentLocation)} for the ${upcomingSegment?.direction ?? 'next'} signal movement. The ${signalWaitSeconds(trip.route).toFixed(1)}-second signal wait is included in the arrival estimate.${upcomingReservation ? ' The FCFS reservation is secured.' : ''}`
                    : `Current ETA from ${nodeDisplayName(trip.currentLocation)}: ${trip.route.eta_seconds.toFixed(1)} seconds.`}
              </Alert>

              <Box>
                <Typography sx={{ fontWeight: 750 }} variant="subtitle1">
                  {trip.status === 'arrived' ? 'Trip complete' : 'Current shortest route'}
                </Typography>
                <Stack direction="row" sx={{ flexWrap: 'wrap', gap: 1, mt: 1.25 }}>
                  {trip.route.path.map((node, index) => (
                    <Chip
                      color={index === 0 ? 'primary' : index === trip.route.path.length - 1 ? 'success' : 'default'}
                      key={`${node}-${index}`}
                      label={index === trip.route.path.length - 1 ? `Destination: ${nodeDisplayName(node)}` : nodeDisplayName(node)}
                      variant={index === 0 ? 'filled' : 'outlined'}
                    />
                  ))}
                </Stack>
              </Box>

              <EvTripMap trip={trip} />

              {upcomingSegment && trip.status !== 'arrived' && (
                <Paper className="next-leg-card" elevation={0}>
                  <Typography color="text.secondary" variant="caption">
                    {trip.motionStage === 'waiting_for_signal' ? 'SIGNAL WAIT' : 'NEXT ROAD LEG'}
                  </Typography>
                  <Typography sx={{ fontWeight: 750, mt: 0.5 }} variant="subtitle1">
                    {nodeDisplayName(upcomingSegment.from)} → {nodeDisplayName(upcomingSegment.to)} · {upcomingSegment.direction}
                  </Typography>
                  <Typography color="text.secondary" sx={{ mt: 0.5 }} variant="body2">
                    {upcomingSegment.source_light_phase} {upcomingSegment.source_active_direction ? `(${upcomingSegment.source_active_direction})` : ''} · signal wait {signalWaitSeconds(trip.route).toFixed(1)}s · road travel {roadTravelSeconds(trip.route).toFixed(1)}s · total leg {upcomingSegment.travel_cost?.toFixed(1) ?? '—'}s
                  </Typography>
                  {upcomingReservation && (
                    <Typography color="primary.main" sx={{ fontWeight: 650, mt: 0.75 }} variant="body2">
                      {upcomingReservation}
                    </Typography>
                  )}
                </Paper>
              )}

              <Stack direction={{ xs: 'column', sm: 'row' }} spacing={1}>
                <Chip label={`Traffic revision: v${trip.route.traffic_version ?? '—'}`} variant="outlined" />
                <Chip label={`Telemetry used: ${formatAge(trip.route.traffic_age_seconds)}`} variant="outlined" />
                <Chip
                  color={trip.route.reservation_status?.startsWith('granted') ? 'primary' : 'default'}
                  label={`FCFS slots: ${grantedReservations} · ${trip.route.reservation_status ?? 'pending'}`}
                  variant="outlined"
                />
                <Chip label={`Estimated total trip time: ${projectedTripSeconds.toFixed(1)}s`} variant="outlined" />
              </Stack>
            </Stack>
          )}
        </Paper>
      </Grid>

      {routeHistory.length > 0 && (
        <Grid size={12}>
          <Paper className="route-history-panel" elevation={0}>
            <Box className="panel-heading">
              <Box>
                <Typography sx={{ fontWeight: 750 }} variant="h6">Re-routing history</Typography>
                <Typography color="text.secondary" variant="body2">Each leg is followed by a new live shortest-path calculation.</Typography>
              </Box>
            </Box>
            <TableContainer>
              <Table size="small">
                <TableHead>
                  <TableRow>
                    <TableCell>From</TableCell>
                    <TableCell>Moved to</TableCell>
                    <TableCell>Route received at this node</TableCell>
                    <TableCell align="right">Wait</TableCell>
                    <TableCell align="right">Road</TableCell>
                    <TableCell align="right">Leg total</TableCell>
                    <TableCell>Signal state</TableCell>
                    <TableCell align="right">Traffic rev.</TableCell>
                  </TableRow>
                </TableHead>
                <TableBody>
                  {routeHistory.map((entry, index) => (
                    <TableRow key={`${entry.currentLocation}-${entry.nextLocation}-${index}`}>
                      <TableCell>{nodeDisplayName(entry.currentLocation)}</TableCell>
                      <TableCell>{nodeDisplayName(entry.nextLocation)}</TableCell>
                      <TableCell>{entry.route.map(nodeDisplayName).join(' → ')}</TableCell>
                      <TableCell align="right">{entry.signalWaitSeconds.toFixed(1)}s</TableCell>
                      <TableCell align="right">{entry.roadTravelSeconds.toFixed(1)}s</TableCell>
                      <TableCell align="right">{entry.totalSeconds.toFixed(1)}s</TableCell>
                      <TableCell>{entry.lightPhase ?? '—'}</TableCell>
                      <TableCell align="right">v{entry.trafficVersion ?? '—'}</TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            </TableContainer>
          </Paper>
        </Grid>
      )}
    </Grid>
  )
}
