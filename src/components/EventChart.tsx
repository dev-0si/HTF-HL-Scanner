import React, { useEffect, useRef } from 'react';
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
} from 'lightweight-charts';
import { HTFEvent, TIMEFRAME_LABELS } from '../types/scanner';
import { getMockCandlesForEvent } from '../services/mockScannerData';
import { BarChart2 } from 'lucide-react';

interface EventChartProps {
  event: HTFEvent;
}

export const EventChart: React.FC<EventChartProps> = ({ event }) => {
  const chartContainerRef = useRef<HTMLDivElement | null>(null);
  const chartApiRef = useRef<IChartApi | null>(null);
  const seriesApiRef = useRef<ISeriesApi<'Candlestick'> | null>(null);

  const tfFullName = TIMEFRAME_LABELS[event.timeframe] || event.timeframe;
  const refSide = event.referenceType ?? 'UNVERIFIED';

  const formatPrice = (price: number): string => {
    const trimTrailingZeros = (value: string) => value.replace(/0+$/, '').replace(/\.$/, '');
    if (price >= 1000) {
      return price.toLocaleString('en-US', {
        minimumFractionDigits: 2,
        maximumFractionDigits: 2,
      });
    } else if (price >= 1) {
      return trimTrailingZeros(price.toFixed(4));
    } else if (price >= 0.001) {
      return trimTrailingZeros(price.toFixed(6));
    } else {
      return trimTrailingZeros(price.toFixed(8));
    }
  };

  useEffect(() => {
    const container = chartContainerRef.current;
    if (!container) return;

    const pricePrecision = event.referenceLevel < 0.001
      ? 8
      : event.referenceLevel < 1
        ? 6
        : event.referenceLevel < 1000
          ? 4
          : 2;
    const minMove = 1 / Math.pow(10, pricePrecision);

    // Initialize TradingView Lightweight Chart (PRD Section 26.5 & design.md Section 17)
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
        vertLine: {
          color: '#38BDF8',
          width: 1,
          style: LineStyle.Dashed,
          labelBackgroundColor: '#14335E',
        },
        horzLine: {
          color: '#38BDF8',
          width: 1,
          style: LineStyle.Dashed,
          labelBackgroundColor: '#14335E',
        },
      },
      rightPriceScale: {
        borderColor: '#1E3A63',
        scaleMargins: {
          top: 0.18,
          bottom: 0.15,
        },
      },
      timeScale: {
        borderColor: '#1E3A63',
        timeVisible: event.timeframe === '4H',
        secondsVisible: false,
        rightOffset: 3,
      },
      handleScroll: {
        mouseWheel: true,
        pressedMouseMove: true,
        horzTouchDrag: true,
        vertTouchDrag: true,
      },
      handleScale: {
        axisPressedMouseMove: true,
        mouseWheel: true,
        pinch: true,
      },
    });

    const candleSeries = chart.addSeries(CandlestickSeries, {
      upColor: '#34D399',
      downColor: '#F87171',
      borderUpColor: '#34D399',
      borderDownColor: '#F87171',
      wickUpColor: '#34D399',
      wickDownColor: '#F87171',
      priceFormat: {
        type: 'price',
        precision: pricePrecision,
        minMove,
      },
    });

    // MOCK DATA (Phase 2): Replace with FastAPI historical/live K-line data in Phase 6
    const mockCandles = event.recentPrices ? getMockCandlesForEvent(event) : [];
    const formattedCandles = mockCandles.map((c) => ({
      time: c.time as UTCTimestamp,
      open: c.open,
      high: c.high,
      low: c.low,
      close: c.close,
    }));

    candleSeries.setData(formattedCandles);

    // PRD Section 26.5 & design.md Section 17.4:
    // Horizontal line at the HTF level labeled HIGH or LOW
    candleSeries.createPriceLine({
      price: event.referenceLevel,
      color: '#F59E0B',
      lineWidth: 2,
      lineStyle: LineStyle.Dashed,
      axisLabelVisible: true,
      axisLabelTextColor: '#000000',
      title: refSide,
    });

    // PRD Section 26.5 & design.md Section 17.4:
    // Event annotation marker on the event candle
    if (formattedCandles.length > 0) {
      const eventCandle = formattedCandles[formattedCandles.length - 1];
      const isHighEvent = refSide === 'HIGH';

      createSeriesMarkers(candleSeries, [
        {
          time: eventCandle.time,
          position: isHighEvent ? 'aboveBar' : 'belowBar',
          color: isHighEvent ? '#34D399' : '#F87171',
          shape: isHighEvent ? 'arrowUp' : 'arrowDown',
          text: event.eventType,
        },
      ]);
    }

    chart.timeScale().fitContent();

    chartApiRef.current = chart;
    seriesApiRef.current = candleSeries;

    // ResizeObserver so chart resizes smoothly with the drawer and fits full-screen on mobile
    const resizeObserver = new ResizeObserver((entries) => {
      for (const entry of entries) {
        const { width, height } = entry.contentRect;
        if (width > 0 && height > 0) {
          chart.applyOptions({ width, height });
        }
      }
    });

    resizeObserver.observe(container);

    return () => {
      resizeObserver.disconnect();
      chart.remove();
      chartApiRef.current = null;
      seriesApiRef.current = null;
    };
  }, [
    event.id,
    event.symbol,
    event.timeframe,
    event.referenceLevel,
    event.referenceType,
    event.eventType,
  ]);

  // Keep latest candle updated when currentPrice ticks on the active event
  useEffect(() => {
    const series = seriesApiRef.current;
    if (!series) return;
    const mockCandles = event.recentPrices ? getMockCandlesForEvent(event) : [];
    if (mockCandles.length === 0) return;
    const last = mockCandles[mockCandles.length - 1];
    series.update({
      time: last.time as UTCTimestamp,
      open: last.open,
      high: last.high,
      low: last.low,
      close: last.close,
    });
  }, [event.currentPrice]);

  return (
    <div className="rounded bg-[#08162B] border border-[#1E3A63] p-3 flex flex-col gap-2">
      <div className="flex items-center justify-between text-[11px] text-[#8d90a0]">
        <span className="flex items-center gap-1.5 font-medium text-[#d4e4fa]">
          <BarChart2 className="w-3.5 h-3.5 text-[#38BDF8]" />
          <span>
            {event.symbol} · {event.timeframe} ({tfFullName})
          </span>
        </span>
        <span className="font-mono-nums text-[#fbbf24]">
          {refSide}: ${formatPrice(event.referenceLevel)}
        </span>
      </div>

      {/* Responsive Chart Viewport: resizes with drawer and expands cleanly on mobile full-screen */}
      <div
        ref={chartContainerRef}
        className="w-full h-[240px] sm:h-[260px] md:h-[220px] rounded overflow-hidden border border-[#1E3A63]/60"
      />
    </div>
  );
};
