import React, { useEffect, useRef, useState } from 'react';
import { createPortal } from 'react-dom';
import {
  createChart,
  CandlestickSeries,
  ColorType,
  CrosshairMode,
  LineStyle,
  createSeriesMarkers,
  UTCTimestamp,
  IChartApi,
  ISeriesApi,
  CandlestickData,
  IRange,
  Time,
} from 'lightweight-charts';
import { HTFEvent, ChartTimeframe, CHART_TIMEFRAMES, CHART_TIMEFRAME_LABELS } from '../types/scanner';
import { BarChart2, Maximize2, Minimize2, MousePointer2, Minus, MoveVertical, TrendingUp, Undo2, Trash2 } from 'lucide-react';

interface EventChartProps {
  event: HTFEvent;
}

type CandleResponse = {
  candles?: Array<Record<string, unknown>>;
};

type DrawingLineStyle = 'solid' | 'dashed' | 'dotted';
type DrawingAppearance = { color?: string; style?: DrawingLineStyle };
type UserDrawing =
  | ({ id: string; kind: 'horizontal'; price: number } & DrawingAppearance)
  | ({ id: string; kind: 'vertical'; time: number } & DrawingAppearance)
  | ({ id: string; kind: 'trend'; startTime: number; startPrice: number; endTime: number; endPrice: number } & DrawingAppearance);
type DrawingTool = 'select' | 'horizontal' | 'vertical' | 'trend';

function drawingDashArray(style: DrawingLineStyle | undefined): string | undefined {
  if (style === 'solid') return undefined;
  return style === 'dotted' ? '2 3' : '6 4';
}

function readStoredDrawings(eventId: string): UserDrawing[] {
  if (typeof window === 'undefined') return [];
  try {
    const value = JSON.parse(window.localStorage.getItem(`htf-chart-drawings:${eventId}`) ?? '[]');
    return Array.isArray(value) ? value.filter((item): item is UserDrawing =>
      item && typeof item.id === 'string' &&
      ((item.kind === 'horizontal' && Number.isFinite(item.price)) ||
       (item.kind === 'vertical' && Number.isFinite(item.time)) ||
       (item.kind === 'trend' && Number.isFinite(item.startTime) && Number.isFinite(item.startPrice) && Number.isFinite(item.endTime) && Number.isFinite(item.endPrice)))
    ) : [];
  } catch {
    return [];
  }
}

function candleTime(value: unknown): UTCTimestamp | null {
  const millis = typeof value === 'number'
    ? value
    : typeof value === 'string'
      ? Date.parse(value)
      : NaN;
  if (!Number.isFinite(millis)) return null;
  return Math.floor(millis / 1000) as UTCTimestamp;
}

function numberValue(value: unknown): number | null {
  const parsed = typeof value === 'number' ? value : Number(value);
  return Number.isFinite(parsed) ? parsed : null;
}

function eventDefaultChartTimeframe(timeframe: HTFEvent['timeframe']): ChartTimeframe {
  return CHART_TIMEFRAMES.includes(timeframe as ChartTimeframe) ? timeframe as ChartTimeframe : 'M';
}

function liveBucketStart(timeframe: ChartTimeframe, now: Date): number {
  const date = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()));
  if (timeframe === '1H') {
    date.setUTCHours(now.getUTCHours());
  } else if (timeframe === '15m') {
    date.setUTCHours(now.getUTCHours());
    date.setUTCMinutes(Math.floor(now.getUTCMinutes() / 15) * 15);
  } else if (timeframe === '5m') {
    date.setUTCHours(now.getUTCHours());
    date.setUTCMinutes(Math.floor(now.getUTCMinutes() / 5) * 5);
  } else if (timeframe === '1m') {
    date.setUTCHours(now.getUTCHours());
    date.setUTCMinutes(now.getUTCMinutes());
  } else if (timeframe === '4H') {
    date.setUTCHours(Math.floor(now.getUTCHours() / 4) * 4);
  } else if (timeframe === 'W') {
    date.setUTCDate(date.getUTCDate() - ((date.getUTCDay() + 6) % 7));
  } else if (timeframe === 'M') {
    date.setUTCDate(1);
  } else if (timeframe === '3M') {
    date.setUTCDate(1);
    date.setUTCMonth(Math.floor(date.getUTCMonth() / 3) * 3);
  } else if (timeframe === '6M') {
    date.setUTCDate(1);
    date.setUTCMonth(Math.floor(date.getUTCMonth() / 6) * 6);
  } else if (timeframe === '1Y') {
    date.setUTCDate(1);
    date.setUTCMonth(0);
  }
  return Math.floor(date.getTime() / 1000);
}

function chartIntervalSeconds(timeframe: ChartTimeframe): number {
  switch (timeframe) {
    case '1m': return 60;
    case '5m': return 5 * 60;
    case '15m': return 15 * 60;
    case '1H': return 60 * 60;
    case '4H': return 4 * 60 * 60;
    case 'D': return 24 * 60 * 60;
    case 'W': return 7 * 24 * 60 * 60;
    case 'M': return 31 * 24 * 60 * 60;
  }
}

export const EventChart: React.FC<EventChartProps> = ({ event }) => {
  const chartContainerRef = useRef<HTMLDivElement | null>(null);
  const chartApiRef = useRef<IChartApi | null>(null);
  const seriesApiRef = useRef<ISeriesApi<'Candlestick'> | null>(null);
  const candlesRef = useRef<CandlestickData<Time>[]>([]);
  const liveCandleRef = useRef<CandlestickData<Time> | null>(null);
  const visibleLogicalRangeRef = useRef<IRange<number> | null>(null);
  const shouldFitContentRef = useRef(true);
  const panDragRef = useRef<{
    pointerId: number;
    startX: number;
    startLogical: number;
    startRange: IRange<number>;
  } | null>(null);
  const [chartTimeframe, setChartTimeframe] = useState<ChartTimeframe>(eventDefaultChartTimeframe(event.timeframe));
  const [isMaximized, setIsMaximized] = useState(false);
  const [candles, setCandles] = useState<CandlestickData<Time>[]>([]);
  const [loading, setLoading] = useState(true);
  const [loadError, setLoadError] = useState(false);
  const [drawingTool, setDrawingTool] = useState<DrawingTool>('select');
  const [drawingColor, setDrawingColor] = useState('#A78BFA');
  const [drawingStyle, setDrawingStyle] = useState<DrawingLineStyle>('dashed');
  const [pendingTrendAnchor, setPendingTrendAnchor] = useState<{ time: number; price: number } | null>(null);
  const [drawingState, setDrawingState] = useState(() => ({ eventId: event.id, drawings: readStoredDrawings(event.id) }));
  const [overlaySize, setOverlaySize] = useState({ width: 0, height: 0 });
  const [overlayRevision, setOverlayRevision] = useState(0);
  const drawings = drawingState.eventId === event.id ? drawingState.drawings : [];

  useEffect(() => {
    setChartTimeframe(eventDefaultChartTimeframe(event.timeframe));
    shouldFitContentRef.current = true;
    visibleLogicalRangeRef.current = null;
    setIsMaximized(false);
    setDrawingTool('select');
    setPendingTrendAnchor(null);
    setDrawingState({ eventId: event.id, drawings: readStoredDrawings(event.id) });
  }, [event.id, event.timeframe]);

  useEffect(() => {
    if (drawingState.eventId !== event.id) return;
    try {
      window.localStorage.setItem(`htf-chart-drawings:${event.id}`, JSON.stringify(drawingState.drawings));
    } catch {
      // Drawings remain available for the current drawer session if storage is unavailable.
    }
  }, [drawingState, event.id]);

  const refSide = event.referenceType ?? 'UNVERIFIED';
  const tfFullName = CHART_TIMEFRAME_LABELS[chartTimeframe] || chartTimeframe;
  const referenceLabel = `${event.timeframe} ${refSide}`;

  const formatPrice = (price: number): string => {
    const trimTrailingZeros = (value: string) => value.replace(/0+$/, '').replace(/\.$/, '');
    if (price >= 1000) return price.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    if (price >= 1) return trimTrailingZeros(price.toFixed(4));
    if (price >= 0.001) return trimTrailingZeros(price.toFixed(6));
    return trimTrailingZeros(price.toFixed(8));
  };

  const handleDrawingPointerDown = (pointerEvent: React.PointerEvent<SVGSVGElement>) => {
    if (drawingTool === 'select') return;
    const chart = chartApiRef.current;
    const series = seriesApiRef.current;
    if (!chart || !series) return;
    const bounds = pointerEvent.currentTarget.getBoundingClientRect();
    const x = pointerEvent.clientX - bounds.left;
    const y = pointerEvent.clientY - bounds.top;
    const price = series.coordinateToPrice(y);
    if (price === null) return;

    pointerEvent.preventDefault();
    if (drawingTool === 'horizontal') {
      const drawing: UserDrawing = {
        id: `${Date.now()}-${Math.random().toString(36).slice(2)}`,
        kind: 'horizontal',
        price,
        color: drawingColor,
        style: drawingStyle,
      };
      setDrawingState((current) => ({
        eventId: event.id,
        drawings: [...(current.eventId === event.id ? current.drawings : []), drawing],
      }));
      setDrawingTool('select');
      return;
    }

    const time = chart.timeScale().coordinateToTime(x);
    if (typeof time !== 'number') return;
    if (drawingTool === 'vertical') {
      const drawing: UserDrawing = {
        id: `${Date.now()}-${Math.random().toString(36).slice(2)}`,
        kind: 'vertical',
        time,
        color: drawingColor,
        style: drawingStyle,
      };
      setDrawingState((current) => ({
        eventId: event.id,
        drawings: [...(current.eventId === event.id ? current.drawings : []), drawing],
      }));
      setDrawingTool('select');
      return;
    }
    if (!pendingTrendAnchor) {
      setPendingTrendAnchor({ time, price });
      return;
    }

    const drawing: UserDrawing = {
      id: `${Date.now()}-${Math.random().toString(36).slice(2)}`,
      kind: 'trend',
      startTime: pendingTrendAnchor.time,
      startPrice: pendingTrendAnchor.price,
      endTime: time,
      endPrice: price,
      color: drawingColor,
      style: drawingStyle,
    };
    setDrawingState((current) => ({
      eventId: event.id,
      drawings: [...(current.eventId === event.id ? current.drawings : []), drawing],
    }));
    setPendingTrendAnchor(null);
    setDrawingTool('select');
  };

  const handlePanPointerDown = (pointerEvent: React.PointerEvent<HTMLDivElement>) => {
    if (drawingTool !== 'select' || pointerEvent.button !== 0) return;
    const chart = chartApiRef.current;
    const container = chartContainerRef.current;
    if (!chart || !container) return;
    const timeScale = chart.timeScale();
    const range = timeScale.getVisibleLogicalRange();
    if (!range) return;
    const bounds = container.getBoundingClientRect();
    const startX = pointerEvent.clientX - bounds.left;
    const startLogical = timeScale.coordinateToLogical(startX);
    if (startLogical === null) return;

    panDragRef.current = { pointerId: pointerEvent.pointerId, startX, startLogical, startRange: range };
    pointerEvent.currentTarget.setPointerCapture(pointerEvent.pointerId);
    pointerEvent.preventDefault();
  };

  const handlePanPointerMove = (pointerEvent: React.PointerEvent<HTMLDivElement>) => {
    const drag = panDragRef.current;
    const chart = chartApiRef.current;
    const container = chartContainerRef.current;
    if (!drag || drag.pointerId !== pointerEvent.pointerId || !chart || !container) return;
    const bounds = container.getBoundingClientRect();
    const currentX = pointerEvent.clientX - bounds.left;
    const currentLogical = chart.timeScale().coordinateToLogical(currentX);
    if (currentLogical === null) return;
    const logicalDelta = drag.startLogical - currentLogical;
    chart.timeScale().setVisibleLogicalRange({
      from: drag.startRange.from + logicalDelta,
      to: drag.startRange.to + logicalDelta,
    });
  };

  const handlePanPointerEnd = (pointerEvent: React.PointerEvent<HTMLDivElement>) => {
    const drag = panDragRef.current;
    if (!drag || drag.pointerId !== pointerEvent.pointerId) return;
    panDragRef.current = null;
    if (pointerEvent.currentTarget.hasPointerCapture(pointerEvent.pointerId)) {
      pointerEvent.currentTarget.releasePointerCapture(pointerEvent.pointerId);
    }
  };

  const undoDrawing = () => {
    if (pendingTrendAnchor) {
      setPendingTrendAnchor(null);
      return;
    }
    setDrawingState((current) => current.eventId === event.id
      ? { ...current, drawings: current.drawings.slice(0, -1) }
      : current);
  };

  const clearDrawings = () => {
    setPendingTrendAnchor(null);
    setDrawingState({ eventId: event.id, drawings: [] });
  };

  // Load stored candles and refresh periodically. The current event price is
  // also applied below between refreshes so the newest bar responds live.
  useEffect(() => {
    let cancelled = false;
    let activeController: AbortController | null = null;
    const instrumentId = event.instrumentId;

    const loadCandles = async () => {
      if (!instrumentId) {
        if (!cancelled) {
          setCandles([]);
          setLoading(false);
          setLoadError(false);
        }
        return;
      }

      activeController?.abort();
      activeController = new AbortController();
      try {
        const query = new URLSearchParams({ instrument_id: instrumentId, timeframe: chartTimeframe, limit: '500' });
        if (event.referenceCandleOpenTime) query.set('anchor_time', event.referenceCandleOpenTime);
        const response = await fetch(`/api/v1/candles?${query.toString()}`, { signal: activeController.signal });
        if (!response.ok) throw new Error(`Candle request failed (${response.status})`);
        const body = await response.json() as CandleResponse;
        const rows = Array.isArray(body.candles) ? body.candles : [];
        const nextCandles = rows.map((row) => {
          const time = candleTime(row.candle_open_time);
          const open = numberValue(row.open_price);
          const high = numberValue(row.high_price);
          const low = numberValue(row.low_price);
          const close = numberValue(row.close_price);
          if (time === null || open === null || high === null || low === null || close === null) return null;
          return { time, open, high, low, close } satisfies CandlestickData<Time>;
        }).filter((candle): candle is CandlestickData<Time> => candle !== null);
        if (!cancelled) {
          setCandles(nextCandles);
          setLoadError(false);
          setLoading(false);
        }
      } catch (error) {
        if (!cancelled && !(error instanceof DOMException && error.name === 'AbortError')) {
          setLoadError(true);
          setLoading(false);
        }
      }
    };

    shouldFitContentRef.current = true;
    visibleLogicalRangeRef.current = null;
    setCandles([]);
    setLoading(true);
    setLoadError(false);
    void loadCandles();
    const refreshTimer = window.setInterval(() => void loadCandles(), 15_000);
    return () => {
      cancelled = true;
      window.clearInterval(refreshTimer);
      activeController?.abort();
    };
  }, [event.instrumentId, chartTimeframe]);

  // Create the chart once per selected event. Timeframe changes replace the
  // candle data while the event reference price line remains attached.
  useEffect(() => {
    const container = chartContainerRef.current;
    if (!container) return;

    const pricePrecision = event.referenceLevel < 0.001 ? 8 : event.referenceLevel < 1 ? 6 : event.referenceLevel < 1000 ? 4 : 2;
    const chart = createChart(container, {
      width: container.clientWidth || 340,
      height: container.clientHeight || 220,
      layout: {
        background: { type: ColorType.Solid, color: '#08162B' },
        textColor: '#8d90a0',
        fontFamily: "'Plus Jakarta Sans', -apple-system, BlinkMacSystemFont, sans-serif",
        fontSize: 10,
      },
      grid: {
        vertLines: { color: 'rgba(30, 58, 99, 0.35)' },
        horzLines: { color: 'rgba(30, 58, 99, 0.35)' },
      },
      crosshair: {
        mode: CrosshairMode.Normal,
        vertLine: { color: '#38BDF8', width: 1, style: LineStyle.Dashed, labelBackgroundColor: '#14335E' },
        horzLine: { color: '#38BDF8', width: 1, style: LineStyle.Dashed, labelBackgroundColor: '#14335E' },
      },
      rightPriceScale: { borderColor: '#1E3A63', scaleMargins: { top: 0.18, bottom: 0.15 } },
      timeScale: {
        borderColor: '#1E3A63',
        timeVisible: chartTimeframe === '4H',
        secondsVisible: false,
        rightOffset: 3,
        shiftVisibleRangeOnNewBar: false,
      },
      handleScroll: { mouseWheel: true, pressedMouseMove: false, horzTouchDrag: true, vertTouchDrag: true },
      handleScale: { axisPressedMouseMove: true, mouseWheel: true, pinch: true },
    });

    const candleSeries = chart.addSeries(CandlestickSeries, {
      upColor: '#34D399',
      downColor: '#F87171',
      borderUpColor: '#34D399',
      borderDownColor: '#F87171',
      wickUpColor: '#34D399',
      wickDownColor: '#F87171',
      priceFormat: { type: 'price', precision: pricePrecision, minMove: 1 / Math.pow(10, pricePrecision) },
    });
    candleSeries.createPriceLine({
      price: event.referenceLevel,
      color: '#F59E0B',
      lineWidth: 2,
      lineStyle: LineStyle.Dashed,
      axisLabelVisible: true,
      axisLabelTextColor: '#000000',
      title: `${event.timeframe} ${refSide}`,
    });

    chartApiRef.current = chart;
    seriesApiRef.current = candleSeries;
    const timeScale = chart.timeScale();
    let overlayRefreshFrame: number | null = null;
    const scheduleOverlayRefresh = () => {
      if (overlayRefreshFrame !== null) return;
      overlayRefreshFrame = window.requestAnimationFrame(() => {
        overlayRefreshFrame = null;
        setOverlayRevision((revision) => revision + 1);
      });
    };
    const rememberVisibleRange = () => {
      const range = timeScale.getVisibleLogicalRange();
      if (range) visibleLogicalRangeRef.current = range;
    };
    const refreshDrawingCoordinates = scheduleOverlayRefresh;
    timeScale.subscribeVisibleTimeRangeChange(rememberVisibleRange);
    timeScale.subscribeVisibleLogicalRangeChange(refreshDrawingCoordinates);
    setOverlaySize({ width: container.clientWidth, height: container.clientHeight });
    const resizeObserver = new ResizeObserver((entries) => {
      for (const entry of entries) {
        if (entry.contentRect.width > 0 && entry.contentRect.height > 0) {
          chart.applyOptions({ width: entry.contentRect.width, height: entry.contentRect.height });
          setOverlaySize({ width: entry.contentRect.width, height: entry.contentRect.height });
        }
      }
    });
    resizeObserver.observe(container);

    return () => {
      resizeObserver.disconnect();
      timeScale.unsubscribeVisibleTimeRangeChange(rememberVisibleRange);
      timeScale.unsubscribeVisibleLogicalRangeChange(refreshDrawingCoordinates);
      if (overlayRefreshFrame !== null) window.cancelAnimationFrame(overlayRefreshFrame);
      chart.remove();
      chartApiRef.current = null;
      seriesApiRef.current = null;
      candlesRef.current = [];
      liveCandleRef.current = null;
    };
  }, [event.id, event.referenceLevel, event.timeframe, refSide, isMaximized]);

  useEffect(() => {
    const chart = chartApiRef.current;
    const series = seriesApiRef.current;
    if (!chart || !series) return;
    const timeScale = chart.timeScale();
    const visibleRange = timeScale.getVisibleLogicalRange() ?? visibleLogicalRangeRef.current;
    candlesRef.current = candles;
    liveCandleRef.current = null;
    series.setData(candles);
    if (candles.length > 0) {
      const referenceTime = event.referenceCandleOpenTime ? candleTime(event.referenceCandleOpenTime) : null;
      const markerCandle = referenceTime === null
        ? candles[candles.length - 1]
        : [...candles].reverse().find((candle) => Number(candle.time) <= referenceTime);
      if (markerCandle) createSeriesMarkers(series, [{
        time: markerCandle.time,
        position: refSide === 'HIGH' ? 'aboveBar' : 'belowBar',
        color: refSide === 'HIGH' ? '#34D399' : '#F87171',
        shape: refSide === 'HIGH' ? 'arrowUp' : 'arrowDown',
        text: [event.timeframe, event.eventType ?? refSide].filter(Boolean).join(' '),
      }]);
      if (shouldFitContentRef.current) {
        timeScale.fitContent();
        shouldFitContentRef.current = false;
      } else {
        if (visibleRange) {
          try {
          timeScale.setVisibleLogicalRange(visibleRange);
          } catch {
            // Keep the prior viewport when its time range is still available.
          }
        }
      }
    }
  }, [candles, event.eventType, event.timeframe, event.referenceCandleOpenTime, refSide, isMaximized]);

  useEffect(() => {
    chartApiRef.current?.applyOptions({ timeScale: { timeVisible: chartTimeframe === '4H' } });
  }, [chartTimeframe]);

  useEffect(() => {
    if (!isMaximized) return;
    const handleKeyDown = (keyboardEvent: KeyboardEvent) => {
      if (keyboardEvent.key === 'Escape') setIsMaximized(false);
    };
    window.addEventListener('keydown', handleKeyDown);
    return () => window.removeEventListener('keydown', handleKeyDown);
  }, [isMaximized]);

  // Keep a provisional current-period candle moving with live event price
  // messages while preserving the reference line at its event price.
  useEffect(() => {
    const series = seriesApiRef.current;
    const timeScale = chartApiRef.current?.timeScale();
    const price = event.currentPrice;
    if (!series || !timeScale || !Number.isFinite(price) || candlesRef.current.length === 0) return;

    const time = liveBucketStart(chartTimeframe, new Date()) as UTCTimestamp;
    const last = candlesRef.current[candlesRef.current.length - 1];
    if (time - Number(last.time) > chartIntervalSeconds(chartTimeframe) * 2) return;
    let live = liveCandleRef.current;
    if (!live || Number(live.time) !== time) {
      const existingBar = Number(last.time) === time ? last : null;
      const open = existingBar?.open ?? last.close;
      live = {
        time,
        open,
        high: Math.max(existingBar?.high ?? open, price),
        low: Math.min(existingBar?.low ?? open, price),
        close: price,
      };
      liveCandleRef.current = live;
    } else {
      live = { ...live, high: Math.max(live.high, price), low: Math.min(live.low, price), close: price };
      liveCandleRef.current = live;
    }
    const visibleRange = timeScale.getVisibleLogicalRange() ?? visibleLogicalRangeRef.current;
    try {
      series.update(live);
      if (visibleRange) timeScale.setVisibleLogicalRange(visibleRange);
    } catch {
      // If the server has already returned a bar for this period, replace its
      // final bar through setData to keep Lightweight Charts' time ordering valid.
      if (Number(last.time) === time) {
        const revised = [...candlesRef.current.slice(0, -1), { ...last, high: Math.max(last.high, price), low: Math.min(last.low, price), close: price }];
        candlesRef.current = revised;
        series.setData(revised);
        if (visibleRange) timeScale.setVisibleLogicalRange(visibleRange);
      }
    }
  }, [event.currentPrice, chartTimeframe, candles]);

  const chartPanel = (
    <div className={`rounded bg-[#08162B] border border-[#1E3A63] p-3 flex flex-col gap-2 ${isMaximized ? 'h-full w-full' : ''}`}>
      <div className="flex items-center justify-between gap-2 text-[11px] text-[#8d90a0]">
        <span className="flex min-w-0 items-center gap-1.5 font-medium text-[#d4e4fa]">
          <BarChart2 className="w-3.5 h-3.5 shrink-0 text-[#38BDF8]" />
          <span className="truncate">{event.symbol} · {chartTimeframe} ({tfFullName})</span>
        </span>
        <div className="flex shrink-0 items-center gap-2">
          <label htmlFor="event-chart-timeframe" className="sr-only">Chart timeframe</label>
          <select
            id="event-chart-timeframe"
            aria-label="Chart timeframe"
            value={chartTimeframe}
            onChange={(e) => setChartTimeframe(e.target.value as ChartTimeframe)}
            className="rounded border border-[#2A4B7C] bg-[#14335E] px-1.5 py-1 text-[10px] text-white outline-none focus:border-[#38BDF8]"
          >
            {CHART_TIMEFRAMES.map((timeframe) => (
              <option key={timeframe} value={timeframe}>{timeframe}</option>
            ))}
          </select>
          <span className="font-mono-nums text-[#fbbf24]">{referenceLabel}: ${formatPrice(event.referenceLevel)}</span>
          <button
            type="button"
            onClick={() => setIsMaximized((current) => !current)}
            aria-label={isMaximized ? 'Restore chart size' : 'Maximize chart'}
            title={isMaximized ? 'Restore chart size (Esc)' : 'Maximize chart'}
            className="rounded border border-[#2A4B7C] bg-[#14335E] p-1 text-[#d4e4fa] hover:border-[#38BDF8] hover:text-white"
          >
            {isMaximized ? <Minimize2 className="h-3.5 w-3.5" /> : <Maximize2 className="h-3.5 w-3.5" />}
          </button>
        </div>
      </div>

      <div className="flex min-h-7 items-center justify-between gap-2">
        <div className="flex items-center gap-1">
          <button
            type="button"
            onClick={() => { setDrawingTool('select'); setPendingTrendAnchor(null); }}
            aria-label="Pan and zoom chart"
            aria-pressed={drawingTool === 'select'}
            title="Pan and zoom"
            className={`rounded p-1.5 ${drawingTool === 'select' ? 'bg-[#1E4778] text-white' : 'text-[#9FB4D0] hover:bg-[#14335E] hover:text-white'}`}
          >
            <MousePointer2 className="h-3.5 w-3.5" />
          </button>
          <button
            type="button"
            onClick={() => { setDrawingTool(drawingTool === 'horizontal' ? 'select' : 'horizontal'); setPendingTrendAnchor(null); }}
            aria-label="Draw horizontal line"
            aria-pressed={drawingTool === 'horizontal'}
            title="Horizontal line"
            className={`rounded p-1.5 ${drawingTool === 'horizontal' ? 'bg-[#1E4778] text-white' : 'text-[#9FB4D0] hover:bg-[#14335E] hover:text-white'}`}
          >
            <Minus className="h-3.5 w-3.5" />
          </button>
          <button
            type="button"
            onClick={() => { setDrawingTool(drawingTool === 'trend' ? 'select' : 'trend'); setPendingTrendAnchor(null); }}
            aria-label="Draw trend line"
            aria-pressed={drawingTool === 'trend'}
            title="Trend line (click two points)"
            className={`rounded p-1.5 ${drawingTool === 'trend' ? 'bg-[#1E4778] text-white' : 'text-[#9FB4D0] hover:bg-[#14335E] hover:text-white'}`}
          >
            <TrendingUp className="h-3.5 w-3.5" />
          </button>
          <button
            type="button"
            onClick={() => { setDrawingTool(drawingTool === 'vertical' ? 'select' : 'vertical'); setPendingTrendAnchor(null); }}
            aria-label="Draw vertical line"
            aria-pressed={drawingTool === 'vertical'}
            title="Vertical line"
            className={`rounded p-1.5 ${drawingTool === 'vertical' ? 'bg-[#1E4778] text-white' : 'text-[#9FB4D0] hover:bg-[#14335E] hover:text-white'}`}
          >
            <MoveVertical className="h-3.5 w-3.5" />
          </button>
          <span className="ml-1 hidden text-[10px] text-[#8d90a0] sm:inline">
            {drawingTool === 'horizontal'
              ? 'Click chart to place line'
              : drawingTool === 'vertical'
                ? 'Click chart to place line'
              : drawingTool === 'trend'
                ? pendingTrendAnchor ? 'Click second point' : 'Click two points'
                : 'Drawings'}
          </span>
        </div>
        <div className="flex items-center gap-1">
          <label className="sr-only" htmlFor="event-chart-drawing-color">Drawing color</label>
          <input
            id="event-chart-drawing-color"
            type="color"
            value={drawingColor}
            onChange={(e) => setDrawingColor(e.target.value)}
            aria-label="Drawing color"
            title="Drawing color"
            className="h-6 w-7 cursor-pointer rounded border border-[#2A4B7C] bg-[#14335E] p-0.5"
          />
          <label className="sr-only" htmlFor="event-chart-drawing-style">Drawing line style</label>
          <select
            id="event-chart-drawing-style"
            aria-label="Drawing line style"
            value={drawingStyle}
            onChange={(e) => setDrawingStyle(e.target.value as DrawingLineStyle)}
            title="Drawing line style"
            className="h-6 rounded border border-[#2A4B7C] bg-[#14335E] px-1 text-[10px] text-white outline-none"
          >
            <option value="solid">Solid</option>
            <option value="dashed">Dashed</option>
            <option value="dotted">Dotted</option>
          </select>
          <button
            type="button"
            onClick={undoDrawing}
            disabled={drawings.length === 0 && !pendingTrendAnchor}
            aria-label="Undo last drawing"
            title="Undo last drawing"
            className="rounded p-1.5 text-[#9FB4D0] hover:bg-[#14335E] hover:text-white disabled:cursor-not-allowed disabled:opacity-35"
          >
            <Undo2 className="h-3.5 w-3.5" />
          </button>
          <button
            type="button"
            onClick={clearDrawings}
            disabled={drawings.length === 0 && !pendingTrendAnchor}
            aria-label="Clear drawings"
            title="Clear drawings"
            className="rounded p-1.5 text-[#9FB4D0] hover:bg-[#14335E] hover:text-white disabled:cursor-not-allowed disabled:opacity-35"
          >
            <Trash2 className="h-3.5 w-3.5" />
          </button>
        </div>
      </div>

      <div
        className={`relative ${isMaximized ? 'min-h-0 flex-1' : ''} ${drawingTool === 'select' ? 'cursor-grab active:cursor-grabbing' : ''}`}
        onPointerDown={handlePanPointerDown}
        onPointerMove={handlePanPointerMove}
        onPointerUp={handlePanPointerEnd}
        onPointerCancel={handlePanPointerEnd}
      >
        <div
          ref={chartContainerRef}
          className={`w-full ${isMaximized ? 'h-full min-h-[240px]' : 'h-[240px] sm:h-[260px] md:h-[220px]'} rounded overflow-hidden border border-[#1E3A63]/60`}
        />
        <svg
          className={`absolute inset-0 z-10 h-full w-full ${drawingTool === 'select' ? 'pointer-events-none' : 'cursor-crosshair'}`}
          viewBox={`0 0 ${overlaySize.width || 1} ${overlaySize.height || 1}`}
          preserveAspectRatio="none"
          onPointerDown={handleDrawingPointerDown}
          data-overlay-revision={overlayRevision}
          aria-label="Chart drawing surface"
        >
          {drawingTool !== 'select' && (
            <rect x="0" y="0" width={overlaySize.width} height={overlaySize.height} fill="transparent" pointerEvents="all" />
          )}
          {drawings.map((drawing) => {
            const color = drawing.color ?? '#A78BFA';
            const dash = drawingDashArray(drawing.style);
            if (drawing.kind === 'horizontal') {
              const y = seriesApiRef.current?.priceToCoordinate(drawing.price);
              return y === null || y === undefined ? null : (
                <line key={drawing.id} x1="0" y1={y} x2={overlaySize.width} y2={y} stroke={color} strokeWidth="1.5" strokeDasharray={dash} />
              );
            }
            const timeScale = chartApiRef.current?.timeScale();
            const series = seriesApiRef.current;
            if (!timeScale || !series) return null;
            if (drawing.kind === 'vertical') {
              const x = timeScale.timeToCoordinate(drawing.time as UTCTimestamp);
              return x === null ? null : (
                <line key={drawing.id} x1={x} y1="0" x2={x} y2={overlaySize.height} stroke={color} strokeWidth="1.5" strokeDasharray={dash} />
              );
            }
            const x1 = timeScale.timeToCoordinate(drawing.startTime as UTCTimestamp);
            const y1 = series.priceToCoordinate(drawing.startPrice);
            const x2 = timeScale.timeToCoordinate(drawing.endTime as UTCTimestamp);
            const y2 = series.priceToCoordinate(drawing.endPrice);
            return x1 === null || y1 === null || x2 === null || y2 === null ? null : (
              <line key={drawing.id} x1={x1} y1={y1} x2={x2} y2={y2} stroke={color} strokeWidth="1.5" strokeDasharray={dash} />
            );
          })}
          {pendingTrendAnchor && (() => {
            const x = chartApiRef.current?.timeScale().timeToCoordinate(pendingTrendAnchor.time as UTCTimestamp);
            const y = seriesApiRef.current?.priceToCoordinate(pendingTrendAnchor.price);
            return x === null || x === undefined || y === null || y === undefined
              ? null
              : <circle cx={x} cy={y} r="3" fill="#A78BFA" />;
          })()}
        </svg>
        {!loading && candles.length === 0 && (
          <div className="pointer-events-none absolute inset-0 flex items-center justify-center text-[11px] text-[#8d90a0]">
            {loadError ? 'Could not load candle data' : 'No candle data available for this timeframe'}
          </div>
        )}
        {loading && candles.length === 0 && (
          <div className="pointer-events-none absolute inset-0 flex items-center justify-center text-[11px] text-[#8d90a0]">
            Loading candles…
          </div>
        )}
      </div>
    </div>
  );

  return isMaximized
    ? createPortal(
        <div className="fixed inset-0 z-[100] bg-[#020817]/95 p-3 md:p-6" role="dialog" aria-modal="true" aria-label="Expanded event chart">
          {chartPanel}
        </div>,
        document.body
      )
    : chartPanel;
};
