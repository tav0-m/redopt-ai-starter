from __future__ import annotations


MAP_INTERFACE_CSS = """
<style>
.redopt-map-panel {
    position: fixed;
    top: 12px;
    right: 12px;
    z-index: 9998;
    width: min(390px, calc(100% - 88px));
    box-sizing: border-box;
    padding: 14px 16px;
    border: 1px solid rgba(15, 23, 42, 0.18);
    border-radius: 12px;
    background: rgba(255, 255, 255, 0.96);
    box-shadow: 0 8px 24px rgba(15, 23, 42, 0.18);
    color: #0f172a;
    font-family: Arial, sans-serif;
}
.redopt-map-panel h1 {
    margin: 0;
    font-size: 20px;
    line-height: 1.2;
}
.redopt-map-panel > p {
    margin: 4px 0 10px;
    color: #475569;
    font-size: 13px;
}
.redopt-direction {
    padding: 9px 0;
    border-top: 1px solid #e2e8f0;
}
.redopt-direction-heading {
    display: flex;
    align-items: center;
    gap: 8px;
    font-size: 13px;
}
.redopt-direction-heading > span:last-child {
    margin-left: auto;
    color: #475569;
}
.redopt-direction-line {
    width: 32px;
    border-top: 5px solid var(--direction-color);
    box-shadow: 0 0 0 2px #ffffff, 0 0 0 3px #334155;
}
.redopt-direction-line-dashed {
    border-top-style: dashed;
}
.redopt-terminal-summary {
    display: grid;
    gap: 3px;
    margin: 7px 0 0 40px;
    color: #334155;
    font-size: 12px;
    line-height: 1.3;
}
.redopt-map-key {
    display: flex;
    gap: 16px;
    padding-top: 8px;
    border-top: 1px solid #e2e8f0;
    font-size: 12px;
}
.redopt-map-key span {
    display: flex;
    align-items: center;
    gap: 5px;
}
.redopt-map-key i {
    display: inline-grid;
    width: 20px;
    height: 20px;
    place-items: center;
    border-radius: 50%;
    color: #ffffff;
    font-style: normal;
    font-weight: 700;
}
.redopt-key-start,
.redopt-terminal-start .redopt-terminal-symbol {
    background: #138a44;
}
.redopt-key-end,
.redopt-terminal-end .redopt-terminal-symbol {
    background: #c62828;
}
.redopt-terminal-wrapper {
    background: transparent;
    border: 0;
}
.redopt-terminal {
    display: flex;
    align-items: center;
    width: max-content;
    font-family: Arial, sans-serif;
    filter: drop-shadow(0 2px 3px rgba(15, 23, 42, 0.38));
}
.redopt-terminal-symbol {
    display: grid;
    width: 30px;
    height: 30px;
    box-sizing: border-box;
    place-items: center;
    border: 3px solid #ffffff;
    border-radius: 50%;
    color: #ffffff;
    font-size: 13px;
    font-weight: 700;
}
.redopt-terminal-label {
    margin-left: -3px;
    padding: 4px 8px 4px 9px;
    border: 2px solid #ffffff;
    border-left: 0;
    border-radius: 0 7px 7px 0;
    background: #172033;
    color: #ffffff;
    font-size: 11px;
    font-weight: 700;
    white-space: nowrap;
}
.redopt-terminal-label-left {
    flex-direction: row-reverse;
}
.redopt-terminal-label-left .redopt-terminal-label {
    margin-right: -3px;
    margin-left: 0;
    padding-right: 9px;
    padding-left: 8px;
    border-right: 0;
    border-left: 2px solid #ffffff;
    border-radius: 7px 0 0 7px;
}
@media (max-width: 640px) {
    .redopt-map-panel {
        top: 8px;
        right: 8px;
        width: calc(100% - 72px);
        padding: 10px 12px;
    }
    .redopt-map-panel h1 {
        font-size: 17px;
    }
    .redopt-terminal-summary {
        margin-left: 0;
    }
}
</style>
"""
