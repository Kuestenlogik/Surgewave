using Kuestenlogik.Surgewave.Control.Models;
using Microsoft.JSInterop;

namespace Kuestenlogik.Surgewave.Control.Services;

/// <summary>Shows guided tours and remembers which were finished.</summary>
public sealed class ShepherdService(IJSRuntime js)
{
    /// <summary>Shows a tour.</summary>
    public async Task StartTourAsync(ShepherdTourDefinition tour)
    {
        await js.InvokeVoidAsync("surgewaveShepherd.startTour", tour);
    }

    /// <summary>Whether the user has finished a tour.</summary>
    public async Task<bool> IsTourCompletedAsync(string tourId)
    {
        return await js.InvokeAsync<bool>("surgewaveShepherd.isTourCompleted", tourId);
    }

    /// <summary>Forgets which tours were finished.</summary>
    public async Task ResetTourProgressAsync()
    {
        await js.InvokeVoidAsync("surgewaveShepherd.resetTourProgress");
    }
}
