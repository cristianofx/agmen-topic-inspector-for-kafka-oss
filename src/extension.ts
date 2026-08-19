import * as vscode from 'vscode';
import { ConnectionProfileStore } from './services/connectionProfileStore';
import { ConnectionService } from './services/connectionService';
import { MainPanelProvider } from './providers/mainPanelProvider';
import { EditConnectionProvider } from './providers/editConnectionProvider';
import { SidebarProvider } from './providers/sidebarProvider';
import { ManageProfilesProvider } from './providers/manageProfilesProvider';
import { ReplayDialogProvider } from './providers/replayDialogProvider';
import { SearchHit } from './core/models/searchHit';
import { ConnectionProfile } from './core/models/connectionProfile';

export async function activate(context: vscode.ExtensionContext) {
    const store = new ConnectionProfileStore(context.globalState, context.secrets);
    const connectionService = new ConnectionService(store);

    const mainPanelProvider = new MainPanelProvider(context.extensionUri, connectionService);
    const editConnectionProvider = new EditConnectionProvider(context.extensionUri, connectionService);
    const sidebarProvider = new SidebarProvider(context.extensionUri);
    const manageProfilesProvider = new ManageProfilesProvider(context.extensionUri, connectionService);
    const replayDialogProvider = new ReplayDialogProvider(context.extensionUri);

    context.subscriptions.push(
        vscode.window.registerWebviewViewProvider(
            SidebarProvider.viewType,
            sidebarProvider
        )
    );

    context.subscriptions.push(
        vscode.commands.registerCommand('kafkaInspector.open', () => {
            mainPanelProvider.openPanel();
        })
    );

    context.subscriptions.push(
        vscode.commands.registerCommand('kafkaInspector.addConnection', async () => {
            const profile = await editConnectionProvider.openAsync();
            if (profile) {
                mainPanelProvider.openPanel();
                mainPanelProvider.refreshProfiles();
                mainPanelProvider.selectProfile(profile.id);
            }
        })
    );

    context.subscriptions.push(
        vscode.commands.registerCommand('kafkaInspector.editConnection', async (profile: ConnectionProfile) => {
            const updated = await editConnectionProvider.openAsync(profile);
            if (updated) {
                mainPanelProvider.openPanel();
                mainPanelProvider.refreshProfiles();
                mainPanelProvider.selectProfile(updated.id);
            }
        })
    );

    context.subscriptions.push(
        vscode.commands.registerCommand('kafkaInspector.manageProfiles', async () => {
            const profiles = connectionService.getProfiles();
            await manageProfilesProvider.openAsync(profiles);
        })
    );

    context.subscriptions.push(
        vscode.commands.registerCommand('kafkaInspector.replayDialog', async (messages: SearchHit[]) => {
            const profiles = connectionService.getProfiles();
            const targetProfile = await replayDialogProvider.openAsync(undefined, profiles, messages.length);
            if (targetProfile) {
                await mainPanelProvider.replayMessages(targetProfile, messages);
            }
        })
    );

    context.subscriptions.push(
        vscode.commands.registerCommand('kafkaInspector.exportJson', () => {
            // Handled by the main panel.
        })
    );

    context.subscriptions.push(
        vscode.commands.registerCommand('kafkaInspector.exportCsv', () => {
            // Handled by the main panel.
        })
    );
}

export function deactivate() {
    // Clean up is handled by panel dispose handlers.
}
