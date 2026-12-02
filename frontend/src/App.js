import React, { useState, useEffect } from 'react';
import axios from 'axios';
import './App.css';
import { API_BASE, STATS_POLL_MS } from './api';
import BrokerStatusGrid from './components/BrokerStatusGrid';
import ConsumerLoadChart from './components/ConsumerLoadChart';
import FaultToleranceControls from './components/FaultToleranceControls';
import PartitionLeadership from './components/PartitionLeadership';

const EMPTY_STATS = { totalEvents: 0, userRegistrations: 0, contentInteractions: 0 };

function App() {
  const [stats, setStats] = useState(EMPTY_STATS);
  const [error, setError] = useState('');

  useEffect(() => {
    const fetchStats = async () => {
      try {
        const response = await axios.get(`${API_BASE}/events/stats`);
        if (response.data.success) {
          const s = response.data.stats;
          setStats({
            totalEvents: s.total_events,
            userRegistrations: s.user_registrations,
            contentInteractions: s.content_interactions,
          });
          setError('');
        }
      } catch (err) {
        console.error('Error fetching event stats:', err);
        setError('Cannot reach the backend. Is it running on ' + API_BASE + '?');
      }
    };
    fetchStats();
    const interval = setInterval(fetchStats, STATS_POLL_MS);
    return () => clearInterval(interval);
  }, []);

  return (
    <div className="App">
      <header>
        <h1>StreamSocial Event Dashboard</h1>
        <p>Real-time Event-Driven Architecture in Action</p>
      </header>

      {error && <div className="fault-message" role="alert">{error}</div>}

      <div className="stats-grid">
        <div className="stat-card">
          <h3>Total Events</h3>
          <div className="stat-number" data-testid="total-events">{stats.totalEvents}</div>
        </div>
        <div className="stat-card">
          <h3>User Registrations</h3>
          <div className="stat-number" data-testid="user-registrations">{stats.userRegistrations}</div>
        </div>
        <div className="stat-card">
          <h3>Content Interactions</h3>
          <div className="stat-number" data-testid="content-interactions">{stats.contentInteractions}</div>
        </div>
      </div>

      <div className="cluster-grid">
        <BrokerStatusGrid />
        <ConsumerLoadChart />
        <FaultToleranceControls />
        <PartitionLeadership />
      </div>
    </div>
  );
}

export default App;
